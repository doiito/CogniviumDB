//! The native stream authorizes every identity before the authority lookup.
//! Only this module can combine an object-policy query with an SQL wire.
use super::wire::SqlWire;
use super::*;

pub(super) struct Guard {
    context: Arc<Mutex<SecurityQueryContext>>,
    witness: Arc<AuthorizedQueryPageWitness>,
    prefix: Option<String>,
}

impl Guard {
    pub(super) fn bind(&self, query: &mut BoundQuery) -> Result<SecuredStreaming> {
        if let Some(prefix) = &self.prefix {
            query.predicates.push(BoundPredicate {
                alias: query.primary_alias.clone(),
                field: "id".into(),
                operator: cognivium_query::PredicateOperator::StartsWith,
                value: prefix.clone().into(),
            });
        }
        let plan = query.authorization_plan().map_err(|_| Error::Forbidden)?;
        let [target] = plan.targets() else {
            return Err(Error::Forbidden);
        };
        if target.entity() != query.entity || target.alias() != query.primary_alias {
            return Err(Error::Forbidden);
        }
        Ok(SecuredStreaming {
            context: self.context.clone(),
            witness: self.witness.clone(),
            authorization: StreamingAuthorization::Entity(target.clone()),
            audit_basis: None,
        })
    }
}

impl Database {
    pub(crate) async fn governed_sql_wire(
        self: &Arc<Self>,
        context: SecurityQueryContext,
        mut request: SqlRequest,
        deadline: Deadline,
    ) -> Result<SqlWire> {
        let hook = context.constrain_query(self, request.max_rows)?;
        if hook.audit_stamp.is_some() {
            // The native page audit record does not bind SQL text and output.
            // Never publish without the required audit evidence.
            return Err(Error::Forbidden);
        }
        request.max_rows = hook.maximum_rows.min(request.max_rows);
        let (tenant, snapshot, remaining) = context.governed_query_scope(
            self,
            request.max_rows,
            Duration::from_millis(request.deadline_ms),
        )?;
        if request.snapshot_seq.is_some_and(|seq| seq != snapshot) {
            return Err(Error::Forbidden);
        }
        request.snapshot_seq = Some(snapshot);
        request.deadline_ms = request.deadline_ms.min(remaining.as_millis() as u64);
        if request.deadline_ms == 0 {
            return Err(Error::DeadlineExceeded);
        }
        let witness = Arc::new(context.capture_query_page_witness());
        let guard = Arc::new(Guard {
            context: Arc::new(Mutex::new(context)),
            witness: witness.clone(),
            prefix: hook.primary_id_prefix,
        });
        let output = self.execute_sql(&tenant, &request, Some(guard)).await?;
        self.encode_sql(output, deadline, Some(witness))
    }
}
