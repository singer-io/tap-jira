import json
import pytz
import singer
import dateparser

from singer import metrics, utils, metadata, Transformer
from singer.transform import SchemaMismatch
from dateutil.parser._parser import ParserError
from .http import Paginator,JiraNotFoundError,IssuesPaginator,JiraForbiddenError
from .context import Context

DEFAULT_PAGE_SIZE = 50

def handle_date_time_schema_mis_match(exception, record, pk_fields): # pylint: disable=inconsistent-return-statements
    """
    Handling exception for date-time value out of range.
    """

    if ("{'format': 'date-time', 'type': ['string', 'null']}"
        in exception.args[0].split("\n\t")[1]):
        nested_keys = exception.args[0].split("\n\t")[1].split(":")[0]

        obj = record.copy()
        # Getting the date value from nested object
        for key in nested_keys.split("."):
            # Convert list index of nested object to integer
            obj = obj[int(key) if key.isnumeric() else key]

        try:
            # Parsing date to catch 'out of range' error
            utils.strptime_to_utc(obj)
        except ParserError as err:

            # Check the error message if the 'year' or 'day' is out of range
            # For Example: year 51502 is out of range: 51502-06-08T14:46:42.000000
            if ("out of range" in str(err)) or (
                # Check the error message if 'month' or ['hours','minutes','seconds'] given in date is not in range
                # example: month must be in 1..12: 5150-33-08T14:46:42.000000
                "must be in" in str(err)):
                LOGGER.warning("Skipping record of: %s due to Date out of range, DATE: %s", dict((pk, record.get(pk)) for pk in pk_fields), obj)
                return True
            else:
                # Raise an error for exception except 'out of range' date
                raise err
    else:
        # Raise a schema mismatch error, other than date out of range values
        raise exception

def raise_if_bookmark_cannot_advance(worklogs):
    # Worklogs can only be queried with a `since` timestamp and
    # provides no way to page through the results. The `since`
    # timestamp has <=, not <, semantics. It also caps the response at
    # 1000 objects. Because of this, if we ever see a page of 1000
    # worklogs that all have the same `updated` timestamp, we cannot
    # tell whether we in fact got all the updates and so we need to
    # raise.
    #
    # That said, a page of 999 worklogs that all have the same
    # timestamp is fine. That just means that 999 worklogs were
    # updated at the same timestamp but that we did, in fact, get them
    # all.
    #
    # The behavior, then, always resyncs the latest `updated`
    # timestamp, no matter how many results are there. If you have 500
    # worklogs updated at T1 and 999 worklogs updated at T2 and
    # `last_updated` is set to T1, the first trip through this will
    # see 1000 items, 500 of which have `updated==T1` and 500 of which
    # have `updated==T2`. Then, `last_updated` is set to T2 and due to
    # the <= semantics, you grab the 999 T2 worklogs which passes this
    # function because there's less than 1000 worklogs of
    # `updated==T2`.
    #
    # OTOH, if you have 1 worklog with `updated==T1` and 1000 worklogs
    # with `updated==T2`, first trip you see 1 worklog at T1 and 999
    # at T2 which this code will think is fine, but second trip
    # through you'll see 1000 worklogs at T2 which will fail
    # validation (because we can't tell whether there would be more
    # that should've been returned).
    LOGGER.debug('Worklog page count: `%s`', len(worklogs))
    worklog_updatedes = [utils.strptime_to_utc(w['updated'])
                         for w in worklogs]
    min_updated = min(worklog_updatedes)
    max_updated = max(worklog_updatedes)
    LOGGER.debug('Worklog min updated: `%s`', min_updated)
    LOGGER.debug('Worklog max updated: `%s`', max_updated)
    if len(worklogs) == 1000 and min_updated == max_updated:
        raise Exception(("Worklogs bookmark can't safely advance."
                         "Every `updated` field is `{}`")
                        .format(worklog_updatedes[0]))


def sync_sub_streams(page):
    for issue in page:
        comments = issue["fields"].pop("comment")["comments"]
        if comments and Context.is_selected(ISSUE_COMMENTS.tap_stream_id):
            for comment in comments:
                comment["issueId"] = issue["id"]
            ISSUE_COMMENTS.write_page(comments)
        changelogs = issue.pop("changelog")["histories"]
        if changelogs and Context.is_selected(CHANGELOGS.tap_stream_id):
            for changelog in changelogs:
                changelog["issueId"] = issue["id"]
            CHANGELOGS.write_page(changelogs)
        transitions = issue.pop("transitions")
        if transitions and Context.is_selected(ISSUE_TRANSITIONS.tap_stream_id):
            for transition in transitions:
                transition["issueId"] = issue["id"]
            ISSUE_TRANSITIONS.write_page(transitions)


def advance_bookmark(worklogs):
    raise_if_bookmark_cannot_advance(worklogs)
    new_last_updated = max(utils.strptime_to_utc(w["updated"])
                           for w in worklogs)
    return new_last_updated


LOGGER = singer.get_logger()


class Stream():
    """Information about and functions for syncing streams for the Jira API.

    Important class properties:

    :var tap_stream_id:
    :var pk_fields: A list of primary key fields
    :var indirect_stream: If True, this indicates the stream cannot be synced
    directly, but instead has its data generated via a separate stream.
    :var forced_replication_method: Replication method of the stream
    :var parent_tap_stream_id: The parent class of the stream (optional)"""

    def __init__(self, tap_stream_id, pk_fields, forced_replication_method, parent_tap_stream_id=None, indirect_stream=False, path=None, cloud_only=False):
        self.tap_stream_id = tap_stream_id
        self.parent_tap_stream_id = parent_tap_stream_id
        self.pk_fields = pk_fields
        # Only used to skip streams in the main sync function
        self.indirect_stream = indirect_stream
        self.path = path
        self.forced_replication_method = forced_replication_method
        # True for streams backed by Cloud-only endpoints; excluded from the
        # catalog for on-prem instances (see Context.client.is_on_prem_instance)
        self.cloud_only = cloud_only

    def __repr__(self):
        return "<Stream(" + self.tap_stream_id + ")>"

    def probe_access(self, client):
        """Make a minimal read request against the stream's endpoint.
        Subclasses override this when the stream is not backed by a plain
        GET on `self.path`. Errors (e.g. JiraForbiddenError) propagate."""
        client.request(self.tap_stream_id, "GET", self.path)

    def check_access(self, client):
        """Verify that the credentials have read access to this stream.
        Returns True if accessible, False if a 403 Forbidden error is raised.
        Child streams always return True """
        if self.parent_tap_stream_id:
            return True

        try:
            self.probe_access(client)
            return True
        except JiraForbiddenError as exc:
            LOGGER.warning(
                "Unauthorized Stream: %s, excluding from catalog. HTTP-Error-Message:'%s'",
                self.tap_stream_id,
                exc,
            )
            return False

    def sync(self):
        page = Context.client.request(self.tap_stream_id, "GET", self.path)
        self.write_page(page)

    def write_page(self, page):
        rec_count = 0
        stream = Context.get_catalog_entry(self.tap_stream_id)
        stream_metadata = metadata.to_map(stream.metadata)
        extraction_time = singer.utils.now()
        for rec in page:
            with Transformer() as transformer:
                try:
                    rec = transformer.transform(rec, stream.schema.to_dict(), stream_metadata)
                except SchemaMismatch as ex:
                    # Checking if schema-mismatch is occurring for datetime value
                    # TDL-19174: Transformation issue for "date out of range"
                    if handle_date_time_schema_mis_match(ex, rec, self.pk_fields):
                        continue    # skipping record for this error
            singer.write_record(self.tap_stream_id, rec, time_extracted=extraction_time)
            rec_count += 1 # increment counter only after the record is written

        with metrics.record_counter(self.tap_stream_id) as counter:
            counter.increment(rec_count) # Do not increment counter for skipped records
            counter.tags["tap_stream_id"] = self.tap_stream_id

def update_user_date(page):
    """
    Transform date value to 'yyyy-mm-dd' format.
    API returns userReleaseDate and userStartDate always in the dd/mm/yyyy format where the month name is in Abbreviation form.
    Dateparser library handles locale value and converts Abbreviation month to number.
    For example, if userReleaseDate is 12/abr/2022 then we are converting it to 2022-04-12.
    """
    if page.get('userReleaseDate'):
        page['userReleaseDate'] = transform_user_date(page['userReleaseDate'])
    if page.get('userStartDate'):
        page['userStartDate'] = transform_user_date(page['userStartDate'])

    return page

class Projects(Stream):
    def probe_access(self, client):
        if client.is_on_prem_instance:
            client.request(self.tap_stream_id, "GET", "/rest/api/2/project")
        else:
            client.request(self.tap_stream_id, "GET", "/rest/api/2/project/search",
                           params={"maxResults": 1})

    @staticmethod
    def _log_forbidden_child(child_stream, project, exc):
        LOGGER.warning(
            "Unauthorized Stream: %s for project %s, skipping its remaining sync for this "
            "project and continuing. HTTP-Error-Message:'%s'",
            child_stream.tap_stream_id, project["id"], exc)

    def sync_project_versions(self, project):
        """Sync `versions` of one project. A 403 here only skips the remaining
        versions of this project; records already written are kept. Only
        JiraForbiddenError is handled, every other error propagates."""
        path = "/rest/api/2/project/{}/version".format(project["id"])
        try:
            pager = Paginator(Context.client, order_by="sequence")
            for page in pager.pages(VERSIONS.tap_stream_id, "GET", path):
                # Transform userReleaseDate and userStartDate values to 'yyyy-mm-dd' format.
                for each_page in page:
                    each_page = update_user_date(each_page)
                VERSIONS.write_page(page)
        except JiraForbiddenError as exc:
            self._log_forbidden_child(VERSIONS, project, exc)

    def sync_project_components(self, project):
        """Sync `components` of one project, tolerating a 403 the same way as
        `sync_project_versions`."""
        path = "/rest/api/2/project/{}/component".format(project["id"])
        try:
            pager = Paginator(Context.client)
            for page in pager.pages(COMPONENTS.tap_stream_id, "GET", path):
                COMPONENTS.write_page(page)
        except JiraForbiddenError as exc:
            self._log_forbidden_child(COMPONENTS, project, exc)

    def sync_on_prem(self):
        """ Sync function for the on prem instances"""
        projects = Context.client.request(
            self.tap_stream_id, "GET", "/rest/api/2/project",
            params={"expand": "description,lead,url,projectKeys"})
        for project in projects:
            # The Jira documentation suggests that a "versions" key may appear
            # in the project, but from my testing that hasn't been the case
            # (even when projects do have versions). Since we are already
            # syncing versions separately, pop this key just in case it
            # appears.
            project.pop("versions", None)
        self.write_page(projects)
        if Context.is_selected(VERSIONS.tap_stream_id):
            for project in projects:
                self.sync_project_versions(project)
        if Context.is_selected(COMPONENTS.tap_stream_id):
            for project in projects:
                self.sync_project_components(project)

    def sync_cloud(self):
        """ Sync function for the cloud instances"""
        offset = 0
        while True:
            params = {
                "expand": "description,lead,url,projectKeys",
                "maxResults": DEFAULT_PAGE_SIZE, # maximum number of results to fetch in a page.
                "startAt": offset #the offset to start at for the next page
            }
            projects = Context.client.request(
                self.tap_stream_id, "GET", "/rest/api/2/project/search",
                params=params)
            for project in projects.get('values'):
                # The Jira documentation suggests that a "versions" key may appear
                # in the project, but from my testing that hasn't been the case
                # (even when projects do have versions). Since we are already
                # syncing versions separately, pop this key just in case it
                # appears.
                project.pop("versions", None)
            self.write_page(projects.get('values'))
            if Context.is_selected(VERSIONS.tap_stream_id):
                for project in projects.get('values'):
                    self.sync_project_versions(project)
            if Context.is_selected(COMPONENTS.tap_stream_id):
                for project in projects.get('values'):
                    self.sync_project_components(project)

            # `isLast` corresponds to whether it is the last page or not.
            if projects.get("isLast"):
                break
            offset = offset + DEFAULT_PAGE_SIZE # next offset to start from

    def sync(self):
        # The documentation https://developer.atlassian.com/cloud/jira/platform/rest/v3/api-group-projects/#api-rest-api-3-project-get
        # suggests that the rest/api/3/project endpoint would be deprecated from the version 3 and w could use project/search endpoint
        # which gives paginated response. However, the on prem servers doesn't allow working on the project/search endpoint. Hence for the cloud
        # instances, the new endpoint would be called which also suggests pagination, but for on prm instances the old endpoint would be called.
        # As we want to include both the cloud as well as the on-prem servers.
        if Context.client.is_on_prem_instance:
            self.sync_on_prem()
        else:
            self.sync_cloud()

class ProjectTypes(Stream):
    def probe_access(self, client):
        client.request(self.tap_stream_id, "GET", "/rest/api/2/project/type")

    def sync(self):
        path = "/rest/api/2/project/type"
        types = Context.client.request(self.tap_stream_id, "GET", path)
        for type_ in types:
            type_.pop("icon")
        self.write_page(types)


class Groups(Stream):
    def probe_access(self, client):
        client.request(self.tap_stream_id, "GET", self.path, params={"maxResults": 1})

    def sync_group_users(self, group_id):
        params = {"groupId": group_id, "includeInactiveUsers": True}
        pager = Paginator(Context.client, items_key="values")
        for page in pager.pages(GROUP_USERS.tap_stream_id, "GET",
                                "/rest/api/2/group/member", params=params):
            for user in page:
                # groupId is not present on the member records, add it to key the composite PK
                user["groupId"] = group_id
            GROUP_USERS.write_page(page)

    def sync(self):
        # /rest/api/2/group/bulk is a Cloud-only endpoint. Streams marked
        # `cloud_only` are excluded from the catalog for on-prem instances,
        # but guard here too in case an older catalog still has it selected.
        if Context.client.is_on_prem_instance:
            LOGGER.warning("The `groups` stream is not supported for on-premise "
                           "Jira instances, skipping sync.")
            return
        pager = Paginator(Context.client, items_key="values")
        # A Group Users 403 should not prevent Groups from syncing.
        group_users_forbidden = False
        for page in pager.pages(self.tap_stream_id, "GET", self.path):
            self.write_page(page)
            if Context.is_selected(GROUP_USERS.tap_stream_id) and not group_users_forbidden:
                for group in page:
                    try:
                        self.sync_group_users(group["groupId"])
                    except JiraForbiddenError as exc:
                        LOGGER.warning(
                            "Unauthorized Stream: %s, skipping its sync and continuing with %s. "
                            "HTTP-Error-Message:'%s'",
                            GROUP_USERS.tap_stream_id, self.tap_stream_id, exc)
                        group_users_forbidden = True
                        break


class GroupUsers(Stream):
    """Indirect child of `groups`, synced through `Groups.sync()`.

    /rest/api/2/group/member has its own Administer Jira permission
    requirement, so access is validated independently of the parent."""

    def check_access(self, client):
        try:
            groups = client.request(
                self.parent_tap_stream_id, "GET", GROUPS.path,
                params={"maxResults": 1}).get("values")
        except JiraForbiddenError:
            return False

        if not groups:
            LOGGER.info("No groups found, unable to verify access to the `%s` stream; "
                        "keeping it in the catalog.", self.tap_stream_id)
            return True

        try:
            client.request(self.tap_stream_id, "GET", "/rest/api/2/group/member",
                           params={"groupId": groups[0]["groupId"], "maxResults": 1})
            return True
        except JiraForbiddenError as exc:
            LOGGER.warning(
                "Unauthorized Stream: %s, excluding from catalog. HTTP-Error-Message:'%s'",
                self.tap_stream_id, exc)
            return False


class Users(Stream):
    @staticmethod
    def _configured_groups():
        config = Context.config or {}
        if config.get("groups"):
            return [g.strip() for g in config["groups"].split(",")]
        return ["jira-administrators",
                "jira-software-users",
                "jira-core-users",
                "jira-users",
                "users"]

    def probe_access(self, client):
        # Groups that do not exist (404) are skipped during sync, so they
        # do not indicate a lack of access; only a 403 propagates.
        for group in self._configured_groups():
            try:
                client.request(self.tap_stream_id, "GET", "/rest/api/2/group/member",
                               params={"groupname": group,
                                       "maxResults": 1,
                                       "includeInactiveUsers": True})
            except JiraNotFoundError as exc:
                if getattr(client, "is_scoped_token", False) is True:
                    LOGGER.warning("Group '%s' was not found or is inaccessible: %s", group, exc)
                continue

    def sync(self):
        max_results = 2

        if Context.config.get("groups"):
            groups = Context.config.get("groups").split(",")
        else:
            groups = ["jira-administrators",
                      "jira-software-users",
                      "jira-core-users",
                      "jira-users",
                      "users"]

        seen_user_keys = set()
        for group in groups:
            group = group.strip()
            try:
                params = {"groupname": group,
                          "maxResults": max_results,
                          "includeInactiveUsers": True}
                pager = Paginator(Context.client, items_key='values')
                for page in pager.pages(self.tap_stream_id, "GET",
                                        "/rest/api/2/group/member",
                                        params=params):
                    unique_users = []
                    for user in page:
                        user_key = tuple(user.get(field) for field in self.pk_fields)
                        if any(value is None for value in user_key):
                            LOGGER.warning("User record missing a primary key value; emitting without deduplication")
                            unique_users.append(user)
                            continue
                        if user_key not in seen_user_keys:
                            seen_user_keys.add(user_key)
                            unique_users.append(user)
                    if unique_users:
                        self.write_page(unique_users)
            except JiraNotFoundError as exc:
                if getattr(Context.client, "is_scoped_token", False) is True:
                    LOGGER.warning("Group '%s' was not found or is inaccessible: %s", group, exc)
                else:
                    LOGGER.info("Could not find group \"%s\", skipping", group)


class Issues(Stream):
    def probe_access(self, client):
        params = {"jql": "updated >= -1d order by updated asc", "maxResults": 1}
        try:
            client.request(self.tap_stream_id, "GET", "/rest/api/2/search/jql", params=params)
        except JiraNotFoundError:
            # Same fallback as sync() for instances without /search/jql
            client.request(self.tap_stream_id, "GET", "/rest/api/2/search", params=params)

    def set_bookmarks_for_issue_sub_streams(self, bookmark_path, bookmark_value):
        '''ISSUE_COMMENTS, CHANGELOGS, and ISSUE_TRANSITIONS are all
        incremental child streams of the incremental stream ISSUES. The
        ISSUES' bookmark is used to query the data for both parent and
        child streams. Every incremental stream is required to have a
        bookmark.
        These child stream bookmarks are not used during the sync.
        '''
        if Context.is_selected(ISSUE_COMMENTS.tap_stream_id):
            bookmark_path[0] = ISSUE_COMMENTS.tap_stream_id
            Context.set_bookmark(bookmark_path, bookmark_value)

        if Context.is_selected(CHANGELOGS.tap_stream_id):
            bookmark_path[0] = CHANGELOGS.tap_stream_id
            Context.set_bookmark(bookmark_path, bookmark_value)

        if Context.is_selected(ISSUE_TRANSITIONS.tap_stream_id):
            bookmark_path[0] = ISSUE_TRANSITIONS.tap_stream_id
            Context.set_bookmark(bookmark_path, bookmark_value)


    def sync(self):
        updated_bookmark = [self.tap_stream_id, "updated"]
        page_num_offset = [self.tap_stream_id, "offset", "page_num"]

        last_updated = Context.update_start_date_bookmark(updated_bookmark)
        timezone = Context.retrieve_timezone()
        start_date = last_updated.astimezone(pytz.timezone(timezone)).strftime("%Y-%m-%d %H:%M")

        jql = "updated >= '{}' order by updated asc".format(start_date)
        params = {"fields": "*all",
                  "expand": "changelog,transitions",
                  "validateQuery": "strict",
                  "jql": jql}
        page_num = Context.bookmark(page_num_offset) or 0
        endpoint = "/rest/api/2/search/jql"
        # Validate which endpoint works
        try:
            # Use a minimal validation request to reduce unnecessary data transfer
            validation_params = dict(params)
            validation_params["maxResults"] = 1
            Context.client.request(tap_stream_id=self.tap_stream_id, method="GET", path=endpoint, params=validation_params)
            pager = IssuesPaginator(Context.client, items_key="issues", page_num=page_num)
            issues_pages = pager.pages(self.tap_stream_id,
                                "GET", endpoint,
                                params=params)
        except JiraNotFoundError as ex:
            if "HTTP-error-code: 404" in str(ex) or "resource you have specified cannot be found" in str(ex).lower():
                LOGGER.warning(
                "Endpoint /rest/api/2/search/jql not supported on this JIRA instance. " \
                "Falling back to /rest/api/2/search."
                )
                pager = Paginator(Context.client, items_key="issues", page_num=page_num)
                issues_pages = pager.pages(self.tap_stream_id,
                                    "GET", "/rest/api/2/search",
                                    params=params)
            else:
                raise
        for page in issues_pages:
            # sync comments and changelogs for each issue
            sync_sub_streams(page)
            for issue in page:
                issue['fields'].pop('worklog', None)
                # The JSON schema for the search endpoint indicates an "operations"
                # field can be present. This field is self-referential, making it
                # difficult to deal with - we would have to flatten the operations
                # and just have each operation include the IDs of other operations
                # it references. However the operations field has something to do
                # with the UI within Jira - I believe the operations are parts of
                # the "menu" bar for each issue. This is of questionable utility,
                # so we decided to just strip the field out for now.
                issue['fields'].pop('operations', None)

                _updated = issue.get("fields", {}).get("updated")
                if _updated:
                    last_updated = utils.strptime_to_utc(_updated)

            self.write_page(page)
            Context.set_bookmark(page_num_offset, pager.next_page_num)
            # Copy parent's bookmark to children
            self.set_bookmarks_for_issue_sub_streams(page_num_offset.copy(), pager.next_page_num)
            singer.write_state(Context.state)
        Context.set_bookmark(page_num_offset, None)
        Context.set_bookmark(updated_bookmark, last_updated)
        # copy parent's bookmark to children
        self.set_bookmarks_for_issue_sub_streams(page_num_offset, None)
        self.set_bookmarks_for_issue_sub_streams(updated_bookmark, last_updated)
        singer.write_state(Context.state)


class Worklogs(Stream):
    def probe_access(self, client):
        since_ts = int(utils.now().timestamp()) * 1000
        client.request(self.tap_stream_id, "GET", "/rest/api/2/worklog/updated",
                       params={"since": since_ts})

    def _fetch_ids(self, last_updated):
        # since_ts uses millisecond precision
        since_ts = int(last_updated.timestamp()) * 1000
        return Context.client.request(
            self.tap_stream_id,
            "GET",
            "/rest/api/2/worklog/updated",
            params={"since": since_ts},
        )

    def _fetch_worklogs(self, ids):
        if not ids:
            return []
        return Context.client.request(
            self.tap_stream_id, "POST", "/rest/api/2/worklog/list",
            headers={"Content-Type": "application/json"},
            data=json.dumps({"ids": ids}),
        )

    def sync(self):
        updated_bookmark = [self.tap_stream_id, "updated"]
        last_updated = Context.update_start_date_bookmark(updated_bookmark)
        while True:
            ids_page = self._fetch_ids(last_updated)
            if not ids_page["values"]:
                break
            ids = [x["worklogId"] for x in ids_page["values"]]
            worklogs = self._fetch_worklogs(ids)

            # Grab last_updated before transform in write_page
            new_last_updated = advance_bookmark(worklogs)

            self.write_page(worklogs)

            last_updated = new_last_updated
            Context.set_bookmark(updated_bookmark, last_updated)
            singer.write_state(Context.state)
            # lastPage is a boolean value based on
            # https://developer.atlassian.com/cloud/jira/platform/rest/v3/?utm_source=%2Fcloud%2Fjira%2Fplatform%2Frest%2F&utm_medium=302#api-api-3-worklog-updated-get
            last_page = ids_page.get("lastPage")
            if last_page:
                break

PROJECTS = Projects("projects", ["id"], forced_replication_method="FULL_TABLE")
VERSIONS = Stream("versions", ["id"], parent_tap_stream_id="projects", indirect_stream=True, forced_replication_method="FULL_TABLE")
COMPONENTS = Stream("components", ["id"], parent_tap_stream_id="projects", indirect_stream=True, forced_replication_method="FULL_TABLE")
ISSUES = Issues("issues", ["id"], forced_replication_method="INCREMENTAL")
ISSUE_COMMENTS = Stream("issue_comments", ["id"], parent_tap_stream_id="issues", indirect_stream=True, forced_replication_method="INCREMENTAL")
ISSUE_TRANSITIONS = Stream("issue_transitions", ["id","issueId"], # Composite primary key
                           parent_tap_stream_id="issues", indirect_stream=True,
                           forced_replication_method="INCREMENTAL")
CHANGELOGS = Stream("changelogs", ["id"], parent_tap_stream_id="issues", indirect_stream=True, forced_replication_method="INCREMENTAL")
GROUPS = Groups("groups", ["groupId"], path="/rest/api/2/group/bulk", forced_replication_method="FULL_TABLE", cloud_only=True)
GROUP_USERS = GroupUsers("group_users", ["groupId", "accountId"], # Composite primary key
                    parent_tap_stream_id="groups", indirect_stream=True,
                    forced_replication_method="FULL_TABLE", cloud_only=True)

ALL_STREAMS = [
    PROJECTS,
    VERSIONS,
    COMPONENTS,
    ProjectTypes("project_types", ["key"], forced_replication_method="FULL_TABLE"),
    Stream("project_categories", ["id"], path="/rest/api/2/projectCategory", forced_replication_method="FULL_TABLE"),
    Stream("resolutions", ["id"], path="/rest/api/2/resolution", forced_replication_method="FULL_TABLE"),
    Stream("roles", ["id"], path="/rest/api/2/role", forced_replication_method="FULL_TABLE"),
    Users("users", ["accountId"], forced_replication_method="FULL_TABLE"),
    ISSUES,
    ISSUE_COMMENTS,
    CHANGELOGS,
    ISSUE_TRANSITIONS,
    Worklogs("worklogs", ["id"], forced_replication_method="INCREMENTAL"),
    GROUPS,
    GROUP_USERS,
]

ALL_STREAM_IDS = [s.tap_stream_id for s in ALL_STREAMS]


class DependencyException(Exception):
    pass


def validate_dependencies():
    errs = []
    selected = [s.tap_stream_id for s in Context.catalog.streams
                if Context.is_selected(s.tap_stream_id)]
    msg_tmpl = ("Unable to extract {0} data. "
                "To receive {0} data, you also need to select {1}.")
    if VERSIONS.tap_stream_id in selected and PROJECTS.tap_stream_id not in selected:
        errs.append(msg_tmpl.format("Versions", "Projects"))
    if COMPONENTS.tap_stream_id in selected and PROJECTS.tap_stream_id not in selected:
        errs.append(msg_tmpl.format("Components", "Projects"))
    if ISSUES.tap_stream_id not in selected:
        if CHANGELOGS.tap_stream_id in selected:
            errs.append(msg_tmpl.format("Changelog", "Issues"))
        if ISSUE_COMMENTS.tap_stream_id in selected:
            errs.append(msg_tmpl.format("Issue Comments", "Issues"))
        if ISSUE_TRANSITIONS.tap_stream_id in selected:
            errs.append(msg_tmpl.format("Issue Transitions", "Issues"))
    if GROUP_USERS.tap_stream_id in selected and GROUPS.tap_stream_id not in selected:
        errs.append(msg_tmpl.format("Group Users", "Groups"))
    if errs:
        raise DependencyException(" ".join(errs))

def transform_user_date(user_date):
    """
    Transform date value to 'yyyy-mm-dd' format.
    API returns userReleaseDate and userStartDate always in the dd/mm/yyyy format where the month name is in Abbreviation form.
    Dateparser library handles locale value and converts Abbreviation month to number.
    For example, if userReleaseDate is 12/abr/2022 then we are converting it to 2022-04-12.
    Then, at the end singer-python will transform any DateTime to %Y-%m-%dT00:00:00Z format.

    All the locales are supported except following below locales,
    Chinese, Italia, Japanese, Korean, Polska, Brasil.
    """
    return dateparser.parse(user_date).strftime('%Y-%m-%d')
