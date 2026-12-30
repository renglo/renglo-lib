# Authorization policies: specification

Status: Phases 0 to 2 are built. Portfolios created through `/v1` use the policy
access model of section 12, where the engine alone decides and document CRUD works
under the `_app` namespace. Older portfolios keep the legacy model described in
sections 5 to 11: the engine runs only when it is given a subject, those portfolios
start in mode `off`, and no controller passes them a subject.

This is the working specification for the policy model. The public page
`ultrahost/documentation/pages/docs/authorization.md` describes the customer
facing surface and is updated in Phase 5, when the surface exists.

Code that implements this document:

| Module | Holds |
| --- | --- |
| `renglo/auth/actions.py` | Object types, verbs, the core catalog, action matching |
| `renglo/auth/subjects.py` | Subject grammar, shape checks, subject matching |
| `renglo/auth/domain.py` | What an extension owns |
| `renglo/auth/policy_document.py` | Checks for the statements of a policy, written by an extension or by an owner |
| `renglo/auth/extension_policies.py` | An extension's `policies_config.json`: finding it (checkout or wheel), loading it, validating it |
| `renglo/auth/policy_engine.py` | `decide`: one request in, one decision out with the reasons. Reads no storage |
| `renglo/auth/policies.py` | Policy documents, the three modes, the action catalog of a portfolio |
| `renglo/auth/policy_service.py` | `PolicyServiceMixin` on `AuthController`: storage, templates, attachments, mode, the gate, explain |
| `renglo/auth/access_service.py` | `AccessServiceMixin`: the policy access model, grants, defaults, migration |
| `renglo/blueprint/app_schemas.py` | Which schema and namespace a collection has |
| `renglo/auth/subject_resolver.py` | Ring name to `(extension, blueprint)` and the concrete subject |
| `renglo/auth/authorize.py` | The `@authorize` decorator, with `subject` |

## 1. Vocabulary

- **Policy**: a portfolio-level document with a list of statements. It has no org.
- **Statement**: `effect` (allow or deny), a `subject`, and a list of `actions`.
- **Subject**: the object or pattern of objects a statement is about.
- **Action**: a verb on an object type, written `type:verb`.
- **Attachment**: a relationship of team, org and policy. It is the only thing that is per org.
- **Template**: a policy an extension ships. An owner or maintainer instantiates it once per portfolio.
- **Domain**: the objects an extension owns, and therefore may grant on.

"Tool" is a legacy word. Tools were renamed extensions, and what used to be
called a tool is now an extension's handler. This document says extension and
handler. The code still carries `tool_id`, `tool_id_param` and the resource kind
`tool`. The policy code uses `extension_id`, and the legacy names stay as aliases
until Phase 6 removes them.

## 2. Policy, statement, attachment

```
policy_id: stable id
name:      free text
version:   integer, bumped on every edit
origin:    { extension, template, template_version } | { author }
statements:
  - sid:     optional label, unique inside the policy
    effect:  allow | deny
    subject: org-free subject, or an instance IRN for one org-bound object
    actions: ["handler:run", "handler:result"]
```

The org is not in the document. An attachment (`team`, `org`, `policy_id`) puts a
policy into effect for a team in one org. Section 11 says how it is stored.

- A policy whose origin is an extension can only be attached under that
  extension's grant in the org.
- An attachment only has effect while the team holds the extension-in-org grant.
- Policies attach to teams, never to users.
- One-org differences use an overlay: a second, small policy attached in that org
  only. Because deny exists, an overlay can narrow or widen the shared policy.

## 3. Subjects

### 3.1 Two spellings

The first segment of every core subject is the extension the object belongs to.
A blueprint has two coordinates: the extension where it lives and its name, so
the same name in two extensions is two different collections. The blueprint
`handle` field is legacy and is never read.

Org-free, which is what a policy stores:

```
handler:schd/run_job
handler:schd/*
collection:schd/schd_jobs
file:schd/schd_jobs/report.pdf
job:schd/*
rule:schd/nightly
```

Instance IRN, which is what the engine builds from a request, and what a
statement may use for one org-bound object such as a document:

```
irn:res:collection:{portfolio}:{org}:schd/schd_jobs
irn:res:document:{portfolio}:{org}:schd/schd_jobs/{idx}
```

In an IRN pattern the portfolio and the org may each be `*`.

Segments may not be empty and may not contain whitespace, `/` or `:`.

### 3.2 Matching

`subject_matches(pattern, target)`. The target is always a concrete subject with
a portfolio and an org, built by the engine.

1. The types must be equal.
2. An org-free pattern matches any portfolio and org. The attachment supplies the org.
3. An instance pattern matches only a target in that portfolio and org. It never
   matches a target without one.
4. Segments are compared one by one. A `*` inside a segment matches any run of
   characters in that segment: `schd_*` matches `schd_jobs`.
5. A final segment that is exactly `*` matches one or more remaining segments.
   `handler:schd/*` matches `handler:schd/run_job` and `handler:schd/run_job/step`.
   It does not match `handler:schd`.
6. Without a trailing `*`, the number of segments must be equal.

### 3.3 Requests for "all of them"

A call that has no single object, such as listing the jobs of an extension,
builds a target whose last segment is `*`: `job:schd/*`. Only a statement that
itself covers all of them matches that target. `job:schd/*` and `job:*` match.
`job:schd/j1` and `job:schd/j*` do not. This is deliberate: permission to list
everything is a blanket permission.

### 3.4 Shape per type

Every core type starts with `{extension}`. That first segment is what decides
who owns the object (section 6).

| Type | Subject path | Open ended | Enforced |
| --- | --- | --- | --- |
| `extension` | `{extension}` | no | yes |
| `collection` | `{extension}/{blueprint}` | no | yes |
| `document` | `{extension}/{blueprint}/{document}` | no | no, stored and ignored |
| `file` | `{extension}/{blueprint}/{file}` | yes | yes |
| `handler` | `{extension}/{handler}` | yes, for sub-routes | yes |
| `job` | `{extension}/{job}` | no | yes |
| `activity` | `{extension}/{event}` | no | yes |
| `heartbeat` | `{extension}/{heartbeat}` | no | yes |
| `rule` | `{extension}/{rule}` | no | yes |
| `graph` | `{extension}/{edge_type}` | no | yes |
| `vector` | `{extension}/{entity_type}` | no | yes |
| `search` | `{extension}/{blueprint}` | no | yes |
| `timeseries` | `{extension}/{key}` | yes | yes |
| `thread` | `{extension}/{entity_type}/{entity_id}` | no | yes |
| `turn` | `{extension}/{entity_type}/{entity_id}/{thread}` | no | yes |
| `workspace` | `{extension}/{entity_type}/{entity_id}/{thread}` | no | yes |

A blueprint has two coordinates: `{extension}`, the extension where it lives,
and `{blueprint}`, its name. The blueprint `handle` field is legacy and is not
part of any subject.

`{extension}` is the extension the object belongs to, which is the extension that
created it. The platform records it in an `extension` field when the object is
created, and the subject is built from that field.

| Type | Which extension |
| --- | --- |
| `extension`, `handler` | The extension itself |
| `collection`, `document`, `file`, `search` | The extension the blueprint comes from, in the blueprint's `extension` field |
| `job`, `activity`, `heartbeat`, `rule` | The extension that created it |
| `graph` | The extension that created the edge type |
| `vector` | The extension that created the vectors of that entity type |
| `timeseries`, `thread`, `turn`, `workspace` | The extension that created it |

The creating extension is the one the request came through. `@authorize` already
receives it, under the legacy name `tool_id`. The policy engine calls it
`extension_id`. A job, activity or rule that targets a handler of
another extension is still owned by its creator. Running it also needs
`handler:run` on the target (D7), and scheduling it needs `handler:schedule`.

An object that was not created by an extension, such as the platform's own
blueprints, the temporary file area, and anything created before the field
existed, uses the reserved coordinate `_platform`, for example
`collection:_platform/sys_threads` or `file:_platform/_tmp/{entity}`. No
extension can be called `_platform`, so no extension can grant there.

## 4. Actions

An action is `type:verb`. Verbs are lowercase letters, digits and underscores.
`type:*` covers every verb of one type. `*` covers everything.
`*` is for policies an owner or maintainer writes. A template may not use it.

The type of the action must equal the type of the subject in the same
statement. `handler:run` goes with a `handler:` subject.

Core catalog (`core_catalog()`):

| Type | Verbs |
| --- | --- |
| `extension` | `access` |
| `collection` | `query`, `get`, `post`, `put`, `delete`, `refresh` |
| `document` | `get`, `put`, `delete` |
| `file` | `read`, `write`, `presign` |
| `handler` | `run`, `check`, `schedule`, `result` |
| `job` | `list`, `get`, `pause`, `resume`, `run_now`, `delete` |
| `activity` | `list`, `get` |
| `heartbeat` | `list`, `set_status` |
| `rule` | `create`, `delete` |
| `graph` | `read`, `write`, `delete` |
| `vector` | `read`, `write`, `delete`, `manage` |
| `search` | `query`, `index`, `delete` |
| `timeseries` | `read`, `write` |
| `thread` | `list`, `query`, `create` |
| `turn` | `list`, `get`, `create`, `update` |
| `workspace` | `list`, `get`, `create`, `update` |

An extension can declare types of its own. They are named `{extension}.{name}`.
An extension can never add a verb to a core type, and a type it declares can
never shadow a core one, because the handle is part of the name.

## 5. Decision rule

Phase 2 builds the engine. The rule is fixed here.

1. Take the request: portfolio, org, subject, action.
2. Collect the user's teams in that portfolio.
3. For each team, take the attachments whose org equals the request org, or is
   `_all`, and whose backing extension grant is in place.
4. Load the policies those attachments name. Keep the statements where
   `subject_matches` is true and `action_matches` is true.
5. For a statement whose origin is an extension, also require that the target
   is inside that extension's domain. Otherwise drop the statement.
6. If any kept statement is a deny, the result is deny.
7. Else if any kept statement is an allow, the result is allow.
8. Else the result is deny.

An explicit deny always wins, across policies and across teams.

## 6. The extension boundary

An extension may only grant on what it owns.

### 6.1 What an extension owns

An extension owns every subject of a core type whose first segment is its
handle, and the types it declares itself.

| Owned | Examples for `schd` |
| --- | --- |
| Its handlers | `handler:schd/run_job`, `handler:schd/*` |
| Its collections, and their documents, files and search | `collection:schd/schd_jobs`, `file:schd/schd_jobs/*`, `search:schd/*` |
| Itself | `extension:schd` |
| Platform functionality on its own objects | `job:schd/*`, `rule:schd/nightly`, `activity:schd/*`, `heartbeat:schd/*`, `graph:schd/follows`, `vector:schd/person`, `thread:schd/person/*` |
| Its own types | Any type named `schd.{name}` |

An extension uses the platform like anyone else. It is limited to its own
objects, not to a smaller set of platform features. A rule that only affects the
handlers of `schd` is `rule:schd/{name}`. A statement that names `rule:data/x`,
`job:*` or `rule:_platform/x` is outside the domain.

Only an owner or maintainer can grant on another extension's objects, on
`_platform`, or across extensions (`job:*`), in a policy they write.

The check on a concrete subject looks at the first segment only. The namespace is
what the extension owns, not the list of handlers or blueprints it ships today, so
a handler or blueprint that is removed never becomes somebody else's. The domain
still reads `package/handlers_config.json` and `blueprints/` for one purpose, the
publish-time lint in section 6.2.

### 6.2 Three checks

1. **Publish.** `validate_manifest` rejects a template that reaches outside the
   domain. It runs when an extension installs, from `ensure_extension_blueprints`,
   and from the command line. An error blocks the install (it is added to
   `failed`). A warning is reported and does not block. A checker that crashes is
   a warning, so a bug in it cannot stop an install.
2. **Instantiate.** The same validation runs on the template of the installed
   extension when an owner or maintainer instantiates it
   (`instantiate_policy_template`). Editing the statements of a template copy is
   held to the same rule.
3. **Evaluate.** The engine clamps any statement with an extension origin to the
   domain, using the exact `ExtensionDomain.contains` on the concrete request
   subject. A bad document in storage still cannot reach outside.

The publish check also lints the blueprint position. `collection:schd/schd_jobs`
must name a blueprint that `schd` ships. `collection:schd/schd_*` passes when it
matches at least one, and `collection:schd/*` passes when `schd` ships any. A
name that `schd` does not ship is rejected as a probable typo. The exact check at
evaluation is what makes every pattern safe.

The blueprint `handle` field is not used for ownership. Every shipped blueprint
has the handle `irma`, so it could not tell extensions apart.

## 7. What an extension ships

An extension ships its policy templates with its source, in a JSON file next to
its `handlers_config.json`:

```
extensions/schd/package/policies_config.json
```

```json
{
  "types": {
    "campaign": {
      "description": "A marketing campaign",
      "path": ["campaign"],
      "actions": { "launch": "Start the campaign", "stop": "Stop it" }
    }
  },
  "policy_templates": {
    "staff": {
      "description": "Day-to-day operators",
      "statements": [
        {
          "sid": "run",
          "effect": "allow",
          "subject": "handler:schd/*",
          "actions": ["handler:run", "handler:result"]
        }
      ]
    }
  }
}
```

Both keys are optional. The platform instantiates the templates from the
installed extension, so the file has to travel with the extension. See the
packaging item in section 10.

Rules, all errors unless noted:

- Only `types` and `policy_templates` are allowed at the top.
- A template statement has only `sid`, `effect`, `subject`, `actions`. It has no org and no portfolio.
- `effect` is `allow` or `deny`. A deny is bound by the same domain as an allow.
- The subject type exists, the path fits the type, and the subject is org-free.
- Every action exists and belongs to the subject's type. A bare `*` is refused.
- The subject is inside the extension's domain.
- `sid` is unique inside a template.
- A statement about a type that is not enforced yet, such as `document`, is a warning.
- A template name is lowercase letters, digits, `-` and `_`.
- A declared type is named `{handle}.{name}`, has a path and at least one action.

### 7.1 Statements an owner or maintainer writes

An owner or maintainer writes policies of their own. They use the same
statement shape with looser rules (`validate_statement` with no domain):

- The subject may be an instance IRN that names one org-bound object.
- The subject may be on any type and any collection.
- `*` is allowed as an action.

### 7.2 Document statements

A policy holds statements about documents even though nothing enforces them.
`document:{extension}/{blueprint}/{id}` and `irn:res:document:{portfolio}:{org}:{extension}/{blueprint}/{id}`
both validate, for allow and for deny, in a template (when the collection is the
extension's own) and in an owner's policy. Each returns a warning that the
statement is stored and has no effect. The engine skips `document` subjects, so
enabling enforcement later needs no change to stored policies.

Check from the command line:

```
python -m renglo.auth.extension_policies extensions/schd
```

## 8. Inventory of call sites

Every method below carries `@authorize()` today, which means org access and
nothing about the action. The target is what Phase 3 makes each one declare. The
subject is built from the method's own arguments, plus the extension the object
belongs to (section 3.4). A controller that receives only a ring name reads
the extension from the `extension` field of the ring's blueprint.

### 8.1 Data and files

| Method | Action | Subject |
| --- | --- | --- |
| `DataController.get_a_b` | `collection:query` | `collection:{extension}/{blueprint}` |
| `DataController.post_a_b` | `collection:post` | `collection:{extension}/{blueprint}` |
| `DataController.get_a_b_c` | `collection:get` | `collection:{extension}/{blueprint}` |
| `DataController.put_a_b_c` | `collection:put` | `collection:{extension}/{blueprint}` |
| `DataController.delete_a_b_c` | `collection:delete` | `collection:{extension}/{blueprint}` |
| `DataController.refresh_s3_cache` | `collection:refresh` | `collection:{extension}/{blueprint}` |
| `FilesController.a_b_post` | `file:write` | `file:{extension}/{blueprint}/{name}` |
| `FilesController.a_b_c_get` | `file:read` | `file:{extension}/{blueprint}/{filename}` |
| `FilesController.a_b_c_presign` | `file:presign` | `file:{extension}/{blueprint}/{filename}` |
| `FilesController.tmp_post` | `file:write` | `file:_platform/_tmp/{entity}` |
| `FilesController.tmp_get` | `file:read` | `file:_platform/_tmp/{entity}` |

`_tmp` is not a collection, so no extension owns it and it uses the `_platform`
coordinate. Only an owner or maintainer can grant on it.

### 8.2 Handlers and scheduling

| Method | Action | Subject |
| --- | --- | --- |
| `SchdController.handler_call` | `handler:run` | `handler:{extension}/{handler}` |
| `SchdController.handler_call_live` | `handler:run` | `handler:{extension}/{handler}` |
| `SchdController.handler_call_async_start` | `handler:run` | `handler:{extension}/{handler}` |
| `SchdController.handler_check` | `handler:check` | `handler:{extension}/{handler}` |
| `SchdController.get_async_result` | `handler:result` | handler of the run, read from the run record |
| `SchdController.get_async_status` | `handler:result` | handler of the run, read from the run record |
| `SchdScheduleMixin.schedule_once` | `handler:schedule` | the target handler in the payload |
| `SchdScheduleMixin.schedule_custom` | `handler:schedule` | the target handler in the payload |
| `SchdScheduleMixin.subscribe` | `handler:schedule` | the target handler in the payload |
| `SchdScheduleMixin.unsubscribe` | `job:delete` | `job:{extension}/{job_id}` |
| `SchdScheduleMixin.pause_job` | `job:pause` | `job:{extension}/{job_id}` |
| `SchdScheduleMixin.resume_job` | `job:resume` | `job:{extension}/{job_id}` |
| `SchdScheduleMixin.run_now` | `job:run_now` and `handler:run` | `job:{extension}/{job_id}`, and the job's handler read from the job record |
| `SchdScheduleMixin.list_jobs` | `job:list` | `job:{extension}/*`, or `job:*` for every extension |
| `SchdScheduleMixin.get_job` | `job:get` | `job:{extension}/{job_id}` |
| `SchdScheduleMixin.list_activity` | `activity:list` | `activity:{extension}/*`, or `activity:*` for every extension |
| `SchdScheduleMixin.get_activity` | `activity:get` | `activity:{extension}/{event_id}` |
| `SchdScheduleMixin.list_heartbeats` | `heartbeat:list` | `heartbeat:{extension}/*`, or `heartbeat:*` for every extension |
| `SchdScheduleMixin.set_heartbeat_status` | `heartbeat:set_status` | `heartbeat:{extension}/{heartbeat_id}` |
| `SchdController.create_rule` | `rule:create` | `rule:{extension}/{name}` |
| `SchdController.remove_rule` | `rule:delete` | `rule:{extension}/{name}` |

### 8.3 Graph, vector, search, timeseries

| Method | Action | Subject |
| --- | --- | --- |
| `GraphController.get_edge`, `list_edges_by_type`, `list_outgoing_edges`, `list_incoming_edges`, `list_edges_between_nodes`, `verify_node_edges_removed`, `find_orphan_edges_for_node`, `scan_orphan_edges_by_type` | `graph:read` | `graph:{extension}/{edge_type}` |
| `GraphController.list_incoming_edges_any_type`, `traverse_dynamic_forward`, `traverse_dynamic_backward` | `graph:read` | `graph:*` |
| `GraphController.traverse` | `graph:read` | one check per entry of `edge_types` |
| `GraphController.put_edge`, `upsert_edge_and_verify` | `graph:write` | `graph:{extension}/{edge_type}` |
| `GraphController.sync_node_edges`, `sync_document_graph_edges` | `graph:write` | one check per edge type it manages |
| `GraphController.remove_edge`, `remove_edge_and_verify` | `graph:delete` | `graph:{extension}/{edge_type}` |
| `GraphController.remove_node_edges`, `remove_document_graph_edges` | `graph:delete` | one check per edge type it removes |
| `VectorController.status`, `query`, `get_vector`, `list_vectors` | `vector:read` | `vector:{extension}/{entity_type}`, or `vector:*` when none is given |
| `VectorController.put_vector` | `vector:write` | `vector:{extension}/{entity_type}` |
| `VectorController.delete_vector` | `vector:delete` | `vector:{extension}/{entity_type}` |
| `VectorController.ensure_index`, `purge_index` | `vector:manage` | `vector:*` |
| `SearchController.search` | `search:query` | `search:{extension}/{datatype}` for each datatype, or `search:*` when none is given |
| `SearchController.index_document` | `search:index` | `search:{extension}/{blueprint}` |
| `SearchController.delete_document` | `search:delete` | `search:{extension}/{blueprint}` |
| `TimeSeriesController.get`, `query` | `timeseries:read` | `timeseries:{extension}/{key}` |
| `TimeSeriesController.put` | `timeseries:write` | `timeseries:{extension}/{key}` |

### 8.4 Chat and sessions

`ChatController` and `SessionController` have the same method names and use the
same types.

| Method | Action | Subject |
| --- | --- | --- |
| `list_threads` | `thread:list` | `thread:{extension}/{entity_type}/{entity_id}` |
| `query_threads` | `thread:query` | `thread:{extension}/{entity_type}/*` |
| `create_thread`, `ensure_latest_thread` | `thread:create` | `thread:{extension}/{entity_type}/{entity_id}` |
| `list_turns` | `turn:list` | `turn:{extension}/{entity_type}/{entity_id}/{thread_id}` |
| `get_turn` | `turn:get` | `turn:{extension}/{entity_type}/{entity_id}/{thread_id}` |
| `create_turn` | `turn:create` | `turn:{extension}/{entity_type}/{entity_id}/{thread_id}` |
| `update_turn`, `append_channel_delivery` | `turn:update` | `turn:{extension}/{entity_type}/{entity_id}/{thread_id}` |
| `list_workspaces` | `workspace:list` | `workspace:{extension}/{entity_type}/{entity_id}/{thread_id}` |
| `get_workspace` | `workspace:get` | `workspace:{extension}/{entity_type}/{entity_id}/{thread_id}` |
| `create_workspace` | `workspace:create` | `workspace:{extension}/{entity_type}/{entity_id}/{thread_id}` |
| `update_workspace` | `workspace:update` | `workspace:{extension}/{entity_type}/{entity_id}/{thread_id}` |

### 8.5 Not covered by `@authorize`

Owner and maintainer operations on portfolios, orgs, teams and policies use
`require_portfolio_owner` and `require_portfolio_maintainer`. They are not
policy-controlled and stay that way. Editing policies is an owner and
maintainer operation by design.

## 9. Decisions

**D1. A blueprint has two coordinates: the extension it comes from and its
name.** The blueprint `handle` field is legacy. Every shipped blueprint has the
handle `irma`, so it never said who owns what, and authorization does not read
it. A new blueprint field, `extension`, says where the blueprint comes from. The
installer sets it from the extension that ships the file (the folder that holds
`blueprints/`), and refuses a file that declares a different extension. It is
part of the schema format. A collection is `collection:{extension}/{blueprint}`.
Objects that were not created by an extension use the reserved coordinate
`_platform`.

**D2. Templates are a JSON file that ships with the extension.** They are not a
blueprint. They live in the extension's source tree as `policies_config.json`,
next to `handlers_config.json`, and travel with the extension. The platform
instantiates them from the installed extension.

**D3. The domain is the name of the extension.** Ownership is the first segment
of a subject. It is not a list read from files, so it cannot drift. The
`blueprints/` folder is still read, only to lint the blueprint position of a
template at publish time.

**D4. Types and actions are not extensible for core types.** An extension can
add types named `{handle}.{name}`. It cannot add verbs to a core type.

**D5. Document statements are held and not enforced.** A policy can hold a
statement about a document, with or without an org, as an allow or a deny. The
engine skips it. See section 7.2.

**D6. An extension uses the platform for its own objects.** There is no claim and
no list of platform types kept for owners. An extension may grant actions on
`job`, `activity`, `heartbeat`, `rule`, `graph`, `vector`, `timeseries`,
`thread`, `turn` and `workspace` too, as long as the subject starts with its own
handle. A rule that only affects the handlers of that extension is
`rule:{extension}/{name}`. What it cannot do is name another extension, `_platform`
or everything (`job:*`).

**D8. An object belongs to the extension that created it.** This holds for
collections, jobs, rules, activity, heartbeats, graph edge types, vectors,
timeseries, threads, turns and workspaces. The platform records the creating
extension in an `extension` field when the object is created. Blueprints get the
field in this release. The other types get it in Phase 2 and 3, when each
controller is changed.

**D7. `job:run_now` requires `handler:run` as well.** Running a job runs its
handler. Requiring both means nobody can run a handler through a job that they
could not start directly. Phase 3 reads the job's handler from the job record
and checks both.

## 10. Open items

These need an answer before the phase that depends on them.

- **Results of an async run.** `get_async_result` receives an extension and a
  request id but no handler name. Phase 3 reads the handler from the run record,
  or the check uses `handler:{extension}/*`.
- **Recording the owner on created objects.** D8 needs an `extension` field on
  jobs, rules, heartbeats, activity, graph edges, vectors, timeseries, threads,
  turns and workspaces, set from the extension the request came through. An
  object without the field is treated as `_platform`, which only an owner or
  maintainer can grant on. Phase 2 and 3 add the field per controller, with a
  backfill for objects that exist today.
- **Blueprints already stored.** Blueprints installed before this release have no
  `extension` field. The installer skips a blueprint that already exists, so it
  does not add the field. A backfill sets it from the extension that ships the
  name. Until then such a blueprint is `_platform`.
- **Two extensions shipping one blueprint name.** A blueprint is stored under
  `irn:blueprint:{handle}:{name}` and every handle is `irma`, so two extensions
  that ship the same name collide in storage. The `extension` field says who it
  came from but does not change the storage key. Moving the key to
  `(extension, name)` is a separate change.
- **Graph calls over many edge types.** `traverse` and `sync_node_edges` take a
  list. The plan is one check per edge type, all of which must pass.
- **Packaging.** Done in Phase 2 for the wheel (section 11.6). Not done: the
  merged `handlers_config.json` that `prepare_handlers_wheelhouse.py` builds for
  the hub has no policy counterpart, because the platform reads templates from
  the installed extension, not from the hub. No extension ships a
  `policies_config.json` yet.
- **Data extension personas.** Today the `data` extension has the roles viewer,
  editor and admin, meant for working with documents. Under the boundary, the
  `data` extension owns only `collection:data/data_onboardings`, so its templates
  cannot grant document access to other extensions' collections. Decide in
  Phase 4 how those personas are expressed.

## 11. Phase 2 as built

### 11.1 Storage

A policy is the entity `irn:entity:portfolio/policy:{portfolio}/{policy_id}`:
`name`, `description`, `version`, `origin`, `statements`, `diverged`, `status`,
`added`, `modified`. `version` goes up on every edit. `diverged` turns true when
the statements of an extension-origin policy are edited. `template_version` in
the origin is a 12 character digest of the template at the time it was copied.

An attachment is two relationships, shaped like the extension grant:

| Rel | Index | Value |
| --- | --- | --- |
| `team:policy` | `irn:rel:team:policy:{team}:*` | policy id |
| `team/policy:org` | `irn:rel:team/policy:org:{team}/{policy}:*` | org id, or `_all` |

Both are in `TEAM_GRANT_REL_TYPES`, so writing one refreshes the team's tree.
Removing a team removes its attachments (`_remove_team_links`).

### 11.2 Trees

The portfolio tree holds every policy once under `policies`, and the portfolio's
`policy_mode`. A team tree holds only `policies: {policy_id: {orgs: [...]}}`. An
edit of a policy rewrites the portfolio tree only. The orgs of a deleted org are
left out, as for extension grants. The engine reads the user's teams and the
portfolio tree from `trees.scope`, so a decision costs no extra reads.

### 11.3 Modes

`policy_mode` on the portfolio is `off`, `shadow` or `enforce`. Only the owner
sets it (`set_policy_mode`). A portfolio without one takes `AUTH_POLICY_MODE` from
config, else `off`.

| Mode | Effect |
| --- | --- |
| `off` | The engine does not run. |
| `shadow` | The engine runs after the legacy checks allow. Each denial is logged as one `AUTH_POLICY_SHADOW {json}` line (user, portfolio, org, subject, action, reason, `legacy: allow`, `engine: deny`). Nothing is enforced. An engine failure is logged and ignored. |
| `enforce` | A denial is a 403 with `policy: {allowed, reason, subject, action}`. An engine failure is a 403. |

Phase 4 uses the shadow log as the gate: a portfolio moves to `enforce` when its
log has no disagreement that is not understood.

### 11.4 `authorize`

`AuthController.authorize(portfolio, org, *, resource, action, tool_id, user_id,
extension_id, subject, checks)`.

- `extension_id` is the new name of `tool_id`. `tool_id` wins when both are given.
- The legacy checks (org access, extension grant) run first and are unchanged. `_all`
  works as before.
- `subject` is one subject or a list, each a `Subject` or text (`handler:schd/run_job`).
  `action` is the action asked of each. `checks` is a list of `(action, subject)`
  for a call that needs different actions on different subjects. A subject without
  portfolio and org takes the request's.
- A subject that cannot be parsed, or an action that is not `type:verb` (`access`
  is not), is a `bad_request` denial. In `shadow` it shows up in the log, so a
  controller that is wired wrongly is found before `enforce`.
- With no subject and no checks nothing changes in any mode.

`explain_access(portfolio, org, subject, action, target_user_id)` returns the
whole decision for a user: every matched statement with its policy, team and `sid`,
the attachments that were skipped and why (`other_org`, `policy_missing`,
`no_backing_grant`), and the statements dropped by the clamp. It runs the engine
whatever the mode is. Owner and maintainer only.

### 11.5 `@authorize`

`@authorize(action="handler:run", subject="handler:{extension}/{handler}")`.
`subject` is a format string over the bound arguments, a `Subject`, a callable
`(self, arguments)`, or a list of those. `extension_id_param` is the new name of
`tool_id_param`.

A substituted value is one path segment. It may not contain `/`, `:`, `*` or
whitespace, and may not be empty, `.` or `..`. The spec `{path:path}` allows `/`
between real segments for open ended types (files). A value that breaks the rule
turns the whole subject invalid, which is a denial wherever policies are enforced.
This keeps a caller from widening a subject through what it sends: `payroll/x`
would otherwise slip past a deny on `handler:schd/payroll` and meet an allow on
`handler:schd/*`.

### 11.6 Where blueprints and manifests come from

- `blueprint_extension(name)` returns the one extension that ships a blueprint
  name, and `None` when none or several do. `SubjectResolver` turns that `None`
  into `_platform`, so an ambiguous name is never claimed by an extension. The
  owner index is built from every folder separately, because the installed index
  is keyed by the legacy handle and would lose a duplicate name.
- A ring name is taken as the blueprint name unless a `ring_blueprint` lookup is
  given. Reading the stored ring is Phase 3.
- `policies_config.json` is found by `locate_from_module` (a checkout keeps it in
  `package/`, a wheel carries it inside the import package) and by
  `locate_from_handle` (the installed package of that name).
- Packaging: `stage_extension_policies` copies `package/policies_config.json`
  to `package/{import}/policies_config.json`. `stage_extension_blueprints` calls it
  first, so `install_backend_packages` and `prepare_handlers_wheelhouse` stage it
  without further change (an extension with a manifest and no blueprints is staged
  too). The publish workflow adds the file to the wheel the way it adds the
  blueprints. All three copies of the staging script and the four workflow files
  are kept identical.

### 11.7 What Phase 2 does not do

- No controller passes a subject yet. Phase 3 does, behind the portfolio mode.
- No console UI for policies. The REST routes and the SDK exist (section 11.8).
- No backfill of `extension` on stored blueprints or created objects (section 10).
- The `tool_id` to `extension_id` rename in the existing code is deferred.

### 11.8 Attaching, the REST routes and the SDK

- `attach_policy` with `_all`: an extension-origin policy needs the team to hold that
  extension in at least one org. The engine applies an `_all` attachment in every org
  where the team holds the extension, so no `_all` grant is ever required. An authored
  policy needs the team to hold any extension in the org (or in one org, for `_all`).
  `get_policy_mode` reads the mode for any maintainer.
- Roles are gone from the public surface. `renglo-api` serves policies under
  `/v1/apps/{app}/authorization/` (`client/policies.py`, routes in
  `client_routes.py`) and `@ultrahost/sdk` exposes `authorization.policies`,
  `authorization.policies.templates`, `authorization.groups.policies`,
  `authorization.enforcement` and `authorization.explain`. `check` and `checkMany`
  are not built.
- Words: the API says app, group and instance where the library says portfolio, team
  and org. The public `"all"` is the library `_all`; the library spelling is refused
  at the edge. Error messages are translated the same way.
- Callers: owner and maintainers for everything, owner only for the mode. Anyone else
  is told the app does not exist. A rejected policy returns its `problems` on the
  error (`error.problems` in the SDK). `PolicyInUse` lists the groups in
  `error.details.groups`.

## 12. The policy access model and `_app`

### 12.1 Two access models

Every request goes through exactly one deciding check.

| `access_model` | Decides | Mode |
| --- | --- | --- |
| absent or `legacy` | The extension grant check, then the gate of section 11 | `off`, `shadow`, `enforce` |
| `policy` | The engine alone | Always `enforce` |

- `POST /v1/apps` calls `create_governed_portfolio`, which stores `access_model: policy`
  in the same write that creates the portfolio. `create_portfolio_funnel` still makes
  legacy portfolios.
- Any stored value other than absent or `legacy` counts as `policy`.
- `set_policy_mode` refuses `off` and `shadow` on a `policy` portfolio (409), and
  `policy_mode_of` ignores a stored or deployment mode there.
- `update_entity` ignores `access_model`, `policy_mode`, `index`, `_id` and `irn`.
- `migrate_to_policy_access` moves a legacy portfolio over. Owner only, one way. It
  seeds the defaults first and writes the flag last.

### 12.2 `_app`

`_app` is the namespace every portfolio comes with, the "extension zero". It holds
what the app owns, such as `collection:_app/notes`. It uses the same subject grammar,
the same grant and the same decision rule that extensions will use. A handle starts
with a letter, so no extension can take the name. `_platform` stays for internal
platform objects and cannot be granted.

### 12.3 Grants

A grant gives a team one namespace in one org or in `_all`. It is stored as
`team:grant` and `team/grant:org`, and appears in the team tree as
`grants: {namespace: {orgs: [...]}}`. These rels are separate from the legacy
extension grants. The legacy check never reads them, and the policy model never reads
legacy grants. Only `_app` can be granted for now (`GRANTABLE_NAMESPACES`).

### 12.4 Decision rule

`authorize` hands a `policy` portfolio to `authorize_by_policy`. It denies when the
org is not a real org of the portfolio, when the call is for a tool or extension,
when the call declares no subject (`no_declared_subject`), and on any error.

The engine then runs with `Grants.strict`:

1. The request subject is concrete and fits its type. A type that is not evaluated
   (`document`) is denied.
2. An allow counts only if its team holds the grant for the namespace of the request
   subject in the request org or in `_all`.
3. A deny counts whether or not that grant exists.
4. Any deny wins, else any allow, else deny.

`_all` widens the set of orgs only. The namespaces reached come from the subject of
each statement and from the grants the team holds.

Attaching needs the team to hold a grant in that org (for `_all`: in some org).

### 12.5 Controllers

`@authorize(governed=(action, subject))` declares what a call protects under the
policy model. Legacy portfolios ignore it and the subject is not built for them.
`scope_param` reads portfolio and org from a dict argument.

`DataController` declares `collection:query` (`get_a_b`, `get_a_b_query`), `get`,
`post`, `put`, `delete` and `refresh`. `get_a_b_query` is now authorized in both
models and returns only rows of the requested org and ring. The `/v1` document
routes check access before any lookup or write.

### 12.6 Schemas

Under `policy`, documents follow only schemas stored under the portfolio id: the
latest published version, or the draft when none is published. They belong to
`_app` whatever `extension` field they carry. A name shipped by an installed
extension that the portfolio has not defined stays in that extension's namespace.
Legacy portfolios keep reading `irma`.

`/v1` contract and data-type writes need the owner or a maintainer. Members of a
group can read them.

### 12.7 Defaults

A new or migrated portfolio gets a team `Editors` with the owner in it, an `_app`
grant for `_all`, and an authored policy `Document access` allowing query, get,
post, put and delete on `collection:_app/*`, attached for `_all`. Both are ordinary
objects.

### 12.8 Legacy routes

`renglo_api/legacy_guard.py` refuses any non-`/v1` request that names a `policy`
portfolio or one of its teams in the path, query or body. It fails closed when the
lookup fails.

### 12.9 Not built yet

- Other building blocks (files, search, graph, vector, timeseries, jobs, chat)
  declare no subject, so they are denied under `policy`. Search, graph and vector
  side effects of a document write are skipped.
- Extensions under `policy`. Installing one is refused. They come after every
  building block works with `_app`.
