# tap-jira

This is a [Singer](https://singer.io) tap that produces JSON-formatted data
following the [Singer
spec](https://github.com/singer-io/getting-started/blob/master/SPEC.md).

This tap:

- Pulls raw data from the [JIRA Cloud REST
  API](https://docs.atlassian.com/jira/REST/cloud/#api/2/)
- Extracts the following resources:
  - [`projects`](https://docs.atlassian.com/jira/REST/cloud/#api/2/project-getAllProjects)
  - [`versions`](https://docs.atlassian.com/jira/REST/cloud/#api/2/project-getProjectVersionsPaginated)
  - [`project_types`](https://docs.atlassian.com/jira/REST/cloud/#api/2/project/type-getAllProjectTypes)
  - [`project_categories`](https://docs.atlassian.com/jira/REST/cloud/#api/2/projectCategory-getAllProjectCategories)
  - [`resolutions`](https://docs.atlassian.com/jira/REST/cloud/#api/2/resolution-getResolutions)
  - [`roles`](https://docs.atlassian.com/jira/REST/cloud/#api/2/role-getProjectRoles)
  - [`users`](https://docs.atlassian.com/jira/REST/cloud/#api/2/user-findUsers)
  - [`issues`](https://docs.atlassian.com/jira/REST/cloud/#api/2/search-search)
  - [`issue_comments`](https://docs.atlassian.com/jira/REST/cloud/#api/2/search-search)
  - [`issue_transitions`](https://docs.atlassian.com/jira/REST/cloud/#api/2/search-search)  
  - [`worklogs`](https://docs.atlassian.com/jira/REST/cloud/#api/2/worklog-getWorklogsForIds)
  - [`groups`](https://developer.atlassian.com/cloud/jira/platform/rest/v2/api-group-groups/#api-rest-api-2-group-bulk-get)
- Outputs the schema for each resource
- Incrementally pulls data based on the input state

## Quick Start

1. Install

    pip install tap-jira

2. Create the config file

   Create a JSON file called `config.json`. Its contents should look like
   (for Basic Auth):

   ```json
    {
        "start_date": "2010-01-01",
        "username": "your-jira-username",
        "password": "your-jira-password",
        "base_url": "https://your-jira-domain",
        "user_agent": "<user-agent>",
        "request_timeout": 300,
        "groups": "jira-administrators, site-admins, jira-software-users"
    }
    ```

   or (for OAuth):

   ```json
   {
     "oauth_client_secret": "<oauth-client-secret>",
     "user_agent": "<user-agent>",
     "oauth_client_id": "<oauth-client-id>",
     "access_token": "<access-token>",
     "cloud_id": "<cloud-id>",
     "refresh_token": "<refresh-token>",
     "start_date": "<i.e. 2017-12-04T19:19:32Z>",
     "request_timeout": 300,
     "groups": "jira-administrators, site-admins, jira-software-users"
   }
   ```

   The `start_date` specifies the date at which the tap will begin pulling data
   (for those resources that support this).

   For Basic Auth, the `base_url` is the URL where your Jira installation
   can be found. For example, it might look like:
   `https://mycompany.atlassian.net`.

   ### Scoped API tokens (Jira Cloud)

   Scoped tokens, including service account tokens, use Atlassian's API
   gateway. Set `auth_type` to `service_account_token` for either a personal
   or service account token. In the connection form, select **Scoped API
   token** as the authentication type and enter the account email and token:

   ```json
   {
     "auth_type": "service_account_token",
     "username": "<account-email>",
     "password": "<scoped-api-token>",
     "base_url": "https://your-site.atlassian.net",
     "start_date": "2017-12-04T19:19:32Z",
     "user_agent": "<user-agent>"
   }
   ```

   Alternatively, specify `cloud_id` instead of `base_url`. The cloud ID is
   the **site** ID, not the organization ID. With `base_url`, the tap looks
   it up anonymously at `/_edge/tenant_info`; only HTTPS
   `*.atlassian.net` site URLs are accepted. For custom domains or if lookup
   fails, supply the cloud ID directly. See Atlassian's
   [cloud ID instructions](https://support.atlassian.com/jira/kb/retrieve-my-atlassian-sites-cloud-id/).
   Requests use HTTPS Basic authentication at
   `https://api.atlassian.com/ex/jira/<cloud_id>`. Do not put credentials in
   the URL.

   Create a token with the following scopes for the streams you need:

   | Streams or endpoint | Required scopes |
   | --- | --- |
   | Issue timezone and preferred connection check (`/myself`) | `read:jira-user` |
   | `projects`, `versions`, `components`, `project_types`, `project_categories`, `resolutions`, `issues`, `issue_comments`, `issue_transitions`, `changelogs`, `worklogs` | `read:jira-work` |
   | `groups` | `read:jira-user` |
   | `users`, `group_users` | All of `read:group:jira`, `read:user:jira`, `read:avatar:jira` |
   | `roles` | All of `read:user:jira`, `read:group:jira`, `read:project-role:jira`, `read:project:jira`, `read:avatar:jira`, `read:project-category:jira` |

   The last two rows use Atlassian's granular read-only alternatives.
   `manage:jira-configuration` is the documented classic alternative for both,
   but also grants management capabilities. The `group_users` stream depends on
   `groups`; issue and project child streams depend on their respective parents.
   The account also needs Jira access and appropriate project permissions;
   group access requires Browse users and groups or the applicable Jira admin
   permission, and roles require Administer Jira. Scopes cannot exceed the
   account's permissions. Atlassian documents these requirements for
   [groups](https://developer.atlassian.com/cloud/jira/platform/rest/v2/api-group-groups/),
   [roles](https://developer.atlassian.com/cloud/jira/platform/rest/v2/api-group-project-roles/),
   and [scopes](https://developer.atlassian.com/cloud/jira/platform/scopes-for-oauth-2-3LO-and-forge-apps/).

   Scope availability for scoped API tokens and complete stream coverage should
   be verified in your Atlassian organization. Token scopes cannot be changed
   after creation; create a new token to add them. Atlassian may return 401,
   403, or 404 for missing permissions or scopes; these responses do not
   identify which scope is missing, so the tap reports the applicable scope
   choices and permissions to check. A scoped-token 401 or a 403 during discovery
   excludes the affected stream (and dependent children) with a warning;
   other streams can still sync. A 403 during sync may skip the affected
   stream or project with a warning. A missing group may also return 404;
   scoped-token group lookups warn that the group may be inaccessible.
   If `/myself` is inaccessible, the tap checks access to another endpoint
   and excludes issues and their children because their timezone is unknown.
   If no alternative endpoint can be accessed, the connection check fails.
   A 401 during sync still fails the request; rediscover after changing scopes.
   A successful connection check does not guarantee access to every stream.

   The `groups` specifies groups for users stream. It is an optional parameter. Default value is `["jira-administrators", "jira-software-users", "jira-core-users", "jira-users", "users"]`.
   The users stream emits each user only once per sync across all configured groups,
   using the catalog primary key (`accountId` on Jira Cloud or `key` on on-prem Jira
   in newly discovered catalogs). If a user appears more than once, the first record
   encountered is emitted. Records missing a primary key value are emitted without
   deduplication. Users are emitted again on subsequent full-table syncs.

4. Run the Tap in Discovery Mode

   ```
   tap-jira -c config.json -d
   ```

   See the Singer docs on discovery mode
   [here](https://github.com/singer-io/getting-started/blob/master/docs/DISCOVERY_MODE.md#discovery-mode).

5. Run the Tap in Sync Mode

   ```
   tap-jira -c config.json -p catalog-file.json
   ```

---

Copyright &copy; 2017 Stitch
