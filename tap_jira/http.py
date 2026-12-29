from datetime import datetime, timedelta
import time
import threading
import re
from urllib.parse import urlsplit
from uuid import UUID
from requests.exceptions import (HTTPError, Timeout)
from requests.auth import HTTPBasicAuth
import requests
from singer import metrics
import singer
import backoff

# Jira OAuth tokens last for 3600 seconds. We set it to 3500 to try to
# come in under the limit.
REFRESH_TOKEN_EXPIRATION_PERIOD = 3500

# The project plan for this tap specified:
# > our past experience has shown that issuing queries no more than once every
# > 10ms can help avoid performance issues
TIME_BETWEEN_REQUESTS = timedelta(microseconds=10e3)

LOGGER = singer.get_logger()

# timeout requests after 300 seconds
REQUEST_TIMEOUT = 300

SCOPED_TOKEN_SCOPES = {
    "test": "read:jira-user",
    "users": ("manage:jira-configuration or all of read:group:jira, "
              "read:user:jira, read:avatar:jira"),
    "groups": "read:jira-user",
    "group_users": ("manage:jira-configuration or all of read:group:jira, "
                    "read:user:jira, read:avatar:jira"),
    "roles": ("manage:jira-configuration or all of read:user:jira, read:group:jira, "
              "read:project-role:jira, read:project:jira, read:avatar:jira, "
              "read:project-category:jira"),
}

class JiraError(Exception):
    def __init__(self, message=None, response=None):
        super().__init__(message)
        self.message = message
        self.response = response

class JiraBackoffError(JiraError):
    pass

class JiraBadRequestError(JiraError):
    pass

class JiraUnauthorizedError(JiraError):
    pass

class JiraForbiddenError(JiraError):
    pass

class JiraSubRequestFailedError(JiraError):
    pass

class JiraBadGatewayError(JiraError):
    pass

class JiraConflictError(JiraError):
    pass

class JiraNotFoundError(JiraError):
    pass

class JiraRateLimitError(JiraBackoffError):
    pass

class JiraServiceUnavailableError(JiraBackoffError):
    pass

class JiraGatewayTimeoutError(JiraError):
    pass

class JiraInternalServerError(JiraError):
    pass

class JiraNotImplementedError(JiraError):
    pass

def should_retry_httperror(exception):
    """ Retry 500-range errors. """
    # An ConnectionError is thrown without a response
    if exception.response is None:
        return True

    return 500 <= exception.response.status_code < 600

ERROR_CODE_EXCEPTION_MAPPING = {
    400: {
        "raise_exception": JiraBadRequestError,
        "message": "A validation exception has occurred."
    },
    401: {
        "raise_exception": JiraUnauthorizedError,
        "message": "Invalid authorization credentials."
    },
    403: {
        "raise_exception": JiraForbiddenError,
        "message": "User does not have permission to access the resource."
    },
    404: {
        "raise_exception": JiraNotFoundError,
        "message": "The resource you have specified cannot be found."
    },
    409: {
        "raise_exception": JiraConflictError,
        "message": "The request does not match our state in some way."
    },
    429: {
        "raise_exception": JiraRateLimitError,
        "message": "The API rate limit for your organisation/application pairing has been exceeded."
    },
    449:{
        "raise_exception": JiraSubRequestFailedError,
        "message": "The API was unable to process every part of the request."
    },
    500: {
        "raise_exception": JiraInternalServerError,
        "message": "The server encountered an unexpected condition which prevented" \
            " it from fulfilling the request."
    },
    501: {
        "raise_exception": JiraNotImplementedError,
        "message": "The server does not support the functionality required to fulfill the request."
    },
    502: {
        "raise_exception": JiraBadGatewayError,
        "message": "Server received an invalid response."
    },
    503: {
        "raise_exception": JiraServiceUnavailableError,
        "message": "API service is currently unavailable."
    },
    504: {
        "raise_exception": JiraGatewayTimeoutError,
        "message": "API service time out, please check Jira server."
    }
}

def check_status(response):
    # Forming a response message for raising custom exception
    try:
        response_json = response.json()
    except Exception: # pylint: disable=broad-except
        response_json = {}
    if response.status_code != 200:
        default_message = ERROR_CODE_EXCEPTION_MAPPING.get(
            response.status_code, {}).get("message", "Unknown Error")
        errors = response_json.get("errorMessages") if isinstance(response_json, dict) else None
        error_message = errors[0] if isinstance(errors, list) and errors else default_message
        message = "HTTP-error-code: {}, Error: {}".format(
            response.status_code, error_message
        )
        exc = ERROR_CODE_EXCEPTION_MAPPING.get(
            response.status_code, {}).get("raise_exception", JiraError)
        raise exc(message, response) from None

def get_request_timeout(config):
    # Get `request_timeout` value from config
    config_request_timeout = config.get('request_timeout')

    # if config request_timeout is other than 0, "0", or "" then use request_timeout
    if config_request_timeout and float(config_request_timeout):
        request_timeout = float(config_request_timeout)
    else:
        # If value is 0, "0", "", or not passed then it set default to 300 seconds
        request_timeout = REQUEST_TIMEOUT
    return request_timeout

def _anonymous_auth(request):
    # Prevent requests from attaching ambient .netrc credentials.
    return request


def scoped_cloud_id(config, timeout):
    cloud_id = config.get("cloud_id")
    if not cloud_id:
        site_url = config.get("base_url", "")
        if "://" not in site_url:
            site_url = "https://" + site_url
        parsed = urlsplit(site_url)
        if (parsed.scheme != "https"
                or not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.atlassian\.net",
                                    parsed.netloc, re.IGNORECASE)
                or parsed.path not in ("", "/") or parsed.query or parsed.fragment):
            raise ValueError("For scoped tokens, provide a cloud_id or an HTTPS "
                             "Atlassian site URL such as https://example.atlassian.net.")
        url = "https://{}/_edge/tenant_info".format(parsed.netloc)
        LOGGER.info("Resolving Jira cloud ID from %s", url)
        try:
            response = requests.get(url, timeout=timeout, allow_redirects=False, auth=_anonymous_auth)
        except requests.RequestException as exc:
            raise ValueError("Cloud ID lookup failed. Check the site URL or provide "
                             "cloud_id directly.") from exc
        if response.status_code != 200:
            raise ValueError("Cloud ID lookup failed with HTTP {}. Check the site URL "
                             "or provide cloud_id directly.".format(response.status_code))
        try:
            data = response.json()
        except ValueError as exc:
            raise ValueError("Cloud ID lookup returned invalid JSON. Check the site URL "
                             "or provide cloud_id directly.") from exc
        cloud_id = data.get("cloudId") if isinstance(data, dict) else None
    try:
        if not isinstance(cloud_id, str) or str(UUID(cloud_id)) != cloud_id.lower():
            raise ValueError
    except (ValueError, AttributeError) as exc:
        raise ValueError("cloud_id must be the Jira site's Cloud ID UUID, not the "
                         "organization ID.") from exc
    return cloud_id.lower()


class Client():
    def __init__(self, config):
        auth_type = config.get("auth_type")
        if auth_type not in (None, "api_token", "service_account_token"):
            raise ValueError("Unsupported Jira auth_type: {}".format(auth_type))
        self.is_scoped_token = auth_type == "service_account_token"
        self.is_cloud = not self.is_scoped_token and 'oauth_client_id' in config.keys()
        self.session = requests.Session()
        self.next_request_at = datetime.now()
        self.user_agent = config.get("user_agent")
        self.login_timer = None
        self.timeout = get_request_timeout(config)
        self.scoped_myself_accessible = True

        # Assign False for cloud Jira instance
        self.is_on_prem_instance = False

        if self.is_cloud:
            LOGGER.info("Using OAuth based API authentication")
            self.auth = None
            self.base_url = 'https://api.atlassian.com/ex/jira/{}{}'
            self.cloud_id = config.get('cloud_id')
            self.access_token = config.get('access_token')
            self.refresh_token = config.get('refresh_token')
            self.oauth_client_id = config.get('oauth_client_id')
            self.oauth_client_secret = config.get('oauth_client_secret')

            # Only appears to be needed once for any 6 hour period. If
            # running the tap for more than 6 hours is needed this will
            # likely need to be more complicated.
            self.refresh_credentials()
            self.test_credentials_are_authorized()
        else:
            LOGGER.info("Using Basic Auth API authentication")
            if self.is_scoped_token:
                cloud_id = scoped_cloud_id(config, self.timeout)
                self.base_url = "https://api.atlassian.com/ex/jira/{}".format(cloud_id)
            else:
                self.base_url = config.get("base_url")
            self.auth = HTTPBasicAuth(config.get("username"), config.get("password"))
            try:
                self.test_basic_credentials_are_authorized()
            except JiraNotFoundError as exc:
                if not self.is_scoped_token:
                    raise
                raise JiraNotFoundError(
                    "{} Check that cloud_id is the Jira site Cloud ID, not the organization ID, "
                    "and that the account can access Jira.".format(exc), exc.response) from exc

    def url(self, path):
        if self.is_cloud:
            return self.base_url.format(self.cloud_id, path)

        # defend against if the base_url does or does not provide https://
        base_url = self.base_url
        base_url = re.sub('^http[s]?://', '', base_url)
        base_url = 'https://' + base_url
        return base_url.rstrip("/") + "/" + path.lstrip("/")

    def _headers(self, headers):
        headers = headers.copy()
        if self.user_agent:
            headers["User-Agent"] = self.user_agent

        if self.is_cloud:
            # Add OAuth Headers
            headers['Accept'] = 'application/json'
            headers['Authorization'] = 'Bearer {}'.format(self.access_token)

        return headers

    @backoff.on_exception(backoff.expo,
                          (requests.exceptions.ConnectionError, HTTPError, Timeout),
                          jitter=None,
                          max_tries=6,
                          giveup=lambda e: not should_retry_httperror(e))
    def send(self, method, path, headers={}, **kwargs):
        if self.is_cloud:
            # OAuth Path
            request = requests.Request(method,
                                       self.url(path),
                                       headers=self._headers(headers),
                                       **kwargs)
        else:
            # Basic Auth Path
            request = requests.Request(method,
                                       self.url(path),
                                       auth=self.auth,
                                       headers=self._headers(headers),
                                       **kwargs)
        if self.is_scoped_token:
            return self.session.send(request.prepare(), timeout=self.timeout, allow_redirects=False)
        return self.session.send(request.prepare(), timeout=self.timeout)

    @backoff.on_exception(backoff.constant,
                          JiraBackoffError,
                          max_tries=10,
                          interval=60)
    def request(self, tap_stream_id, *args, **kwargs):
        wait = (self.next_request_at - datetime.now()).total_seconds()
        if wait > 0:
            time.sleep(wait)
        with metrics.http_request_timer(tap_stream_id) as timer:
            response = self.send(*args, **kwargs)
            self.next_request_at = datetime.now() + TIME_BETWEEN_REQUESTS
            timer.tags[metrics.Tag.http_status_code] = response.status_code
            timer.tags["http_method"] = response.request.method
            timer.tags["tap_stream_id"] = tap_stream_id
            timer.tags["endpoint"] = response.url
        try:
            check_status(response)
        except (JiraUnauthorizedError, JiraForbiddenError, JiraNotFoundError) as exc:
            if not self.is_scoped_token:
                raise
            path = args[1] if len(args) > 1 else kwargs.get("path")
            if path == "/rest/api/2/serverInfo":
                raise
            scope = (SCOPED_TOKEN_SCOPES["test"] if path == "/rest/api/2/myself"
                     else SCOPED_TOKEN_SCOPES.get(tap_stream_id, "read:jira-work"))
            raise type(exc)(
                "{} For stream '{}', check the required token scopes: {}; also check the account's "
                "Jira permissions; recreate the token if its scopes are missing.".format(
                    exc, tap_stream_id, scope), exc.response) from exc
        return response.json()

    # backoff for Timeout error is already included in "Exception"
    # as it's a parent class of "Timeout" error
    @backoff.on_exception(backoff.expo, Exception, max_tries=3)
    def refresh_credentials(self):
        body = {"grant_type": "refresh_token",
                "client_id": self.oauth_client_id,
                "client_secret": self.oauth_client_secret,
                "refresh_token": self.refresh_token}
        try:
            resp = self.session.post(
                "https://auth.atlassian.com/oauth/token",
                data=body,
                timeout=self.timeout)
            resp.raise_for_status()
            self.access_token = resp.json()['access_token']
        except Exception as ex:
            error_message = str(ex)
            if resp:
                error_message = error_message + ", Response from Jira: {}".format(resp.text)
            raise Exception(error_message) from ex
        finally:
            LOGGER.info("Starting new login timer")
            self.login_timer = threading.Timer(REFRESH_TOKEN_EXPIRATION_PERIOD,
                                               self.refresh_credentials)
            self.login_timer.start()

    def test_credentials_are_authorized(self):
        # Assume that everyone has issues, so we try and hit that endpoint.
        # A 403 means the credentials are valid but cannot read issues; this
        # must not abort the run, as the `issues` stream is excluded from the
        # catalog during discovery instead (see `_apply_access_checks`).
        try:
            self.request("issues", "GET", "/rest/api/3/search/jql",
                         params={"jql": "updated >= -1d", "maxResults": 1})
        except JiraForbiddenError as exc:
            LOGGER.warning("Credentials cannot read issues, HTTP-Error-Message:'%s'", exc)

    def test_basic_credentials_are_authorized(self):
        # Make a call to myself endpoint for verify creds
        # Here, we are retrieving serverInfo for the Jira instance by which credentials will also be verified.
        # Assign True value to is_on_prem_instance property for on-prem Jira instance
        try:
            self.request("test","GET","/rest/api/2/myself")
        except (JiraUnauthorizedError, JiraForbiddenError) as exc:
            if not self.is_scoped_token:
                raise
            probes = (
                ("worklogs", "/rest/api/2/worklog/updated",
                 {"since": int(datetime.now().timestamp() * 1000)}),
                ("roles", "/rest/api/2/role", {}),
                ("groups", "/rest/api/2/group/bulk", {"maxResults": 1}),
            )
            for stream, path, params in probes:
                try:
                    self.request(stream, "GET", path, params=params)
                    break
                except (JiraUnauthorizedError, JiraForbiddenError):
                    continue
            else:
                raise exc
            self.scoped_myself_accessible = False
            LOGGER.warning("Cannot access /myself; issues and their child streams will be "
                           "excluded because the Jira timezone is unavailable. %s", exc)
        self.is_on_prem_instance = self.request("users","GET","/rest/api/2/serverInfo").get('deploymentType') == "Server"

class Paginator():
    def __init__(self, client, page_num=0, order_by=None, items_key="values"):
        self.client = client
        self.next_page_num = page_num
        self.order_by = order_by
        self.items_key = items_key

    def pages(self, *args, **kwargs):
        """Returns a generator which yields pages of data. When a given page is
        yielded, the next_page_num property can be used to know what the index
        of the next page is (useful for bookmarking).

        :param args: Passed to Client.request
        :param kwargs: Passed to Client.request
        """
        params = kwargs.pop("params", {}).copy()
        while self.next_page_num is not None:
            params["startAt"] = self.next_page_num
            if self.order_by:
                params["orderBy"] = self.order_by
            response = self.client.request(*args, params=params, **kwargs)
            if self.items_key:
                page = response[self.items_key]
            else:
                page = response

            # Accounts for responses that don't nest their results in a
            # key by falling back to the params `maxResults` setting.
            if 'maxResults' in response:
                max_results = response['maxResults']
            else:
                max_results = params['maxResults']

            if len(page) < max_results:
                self.next_page_num = None
            else:
                self.next_page_num += max_results

            if page:
                yield page

class IssuesPaginator(Paginator):

    def pages(self, *args, **kwargs):
        """Returns a generator which yields pages of data. When a given page is
        yielded, the next_page_num property can be used to know what the index
        of the next page is (useful for bookmarking).

        :param args: Passed to Client.request
        :param kwargs: Passed to Client.request
        """
        params = kwargs.pop("params", {}).copy()
        has_more_pages = True

        while has_more_pages:
            if self.next_page_num:
                if isinstance(self.next_page_num, str):
                    params["nextPageToken"] = self.next_page_num
            if self.order_by:
                params["orderBy"] = self.order_by
            response = self.client.request(*args, params=params, **kwargs)
            if self.items_key:
                page = response[self.items_key]
            else:
                page = response

            # Accounts for responses that don't nest their results in a
            # key by falling back to the params `maxResults` setting.
            if 'isLast' in response:
                has_more_pages = bool(not response["isLast"])

            self.next_page_num = response.get("nextPageToken") or None

            if page:
                yield page
