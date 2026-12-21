# CogniviumDB object policy kernel

This crate evaluates immutable, tenant-local object, relationship and field rules.
It is a foundation component. Engine/HTTP/SDK enforcement, trusted label storage,
current-policy acquisition and durable policy publication are separate integration
work; this crate alone does not make an application enforce object authorization.

Policy format is `cognivium.object-policy.v1`. All fields are closed, generation
is nonzero, and the complete raw and canonical configuration is limited to 1 MiB.
There are at most 256 rules, 64 values per selector/field list and 32 labels per
selector/resource. Unknown/duplicate JSON members and duplicate rule IDs fail.
Rules and sets are canonicalized before computing the domain-separated BLAKE3
digest; generation is part of that digest.

```json
{
  "format": "cognivium.object-policy.v1",
  "tenant": "tenant-a",
  "generation": 7,
  "rules": [
    {
      "id": "reviewed-claims",
      "effect": "allow",
      "actions": ["knowledge.read"],
      "selector": {
        "subjects": ["subject-a"],
        "purposes": ["answer"],
        "workspaces": ["workspace-a"],
        "kinds": ["claim"],
        "labels": {"review": "approved"}
      },
      "fields": {"all": false, "names": ["title", "body"]}
    }
  ]
}
```

Adapters build a borrowed `RequestContext` from authenticated identity and narrowed
capabilities, and a `ResourceView` from trusted authority metadata. Business
attributes and client-provided labels must not be treated as trusted authority.
The context generation means the acquired **object-policy** generation; identity
trust/token generations must be checked separately by the authentication adapter.

The caller supplies one `EvaluationBudget` with a monotonic absolute deadline and
remaining work shared across rows, relationship endpoints and fields. Authorization
does no heap allocation, networking, I/O or global mutable state access. Errors
carry only closed codes, and Debug views redact identity and policy content.
Budget exhaustion and deadline expiry reject the check even after an earlier
matching allow. A grant borrows its immutable snapshot, context and resource.

Empty selector sets mean an unconstrained dimension; `actions` must be nonempty.
Optional attributes must exist to match a nonempty selector. A scoped request
cannot cross workspace even if a rule lists both workspaces. Default is deny;
deny-all overrides row allow. Field deny overrides field allow, and whole-object
mutations require allow-all with no applicable field denial. A row grant is not
a whole-object mutation permit.

`authorize_relationship` additionally verifies grants on both actual endpoints
and their `(kind, id)` against the trusted `RelationshipView`. Adapters must obtain
endpoint identities from the stored edge, not from caller-supplied substitutes.
The relation grant does not authorize disclosure of arbitrary endpoint fields.
Historical data must use a newly acquired current policy lease; retaining an old
snapshot object is not proof that its permissions remain current.
