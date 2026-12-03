//! Conservative evaluation of PV selectors against the target's actual labels.
use k8s_openapi::api::core::v1::{Node, PersistentVolume};
pub fn admits(pv: &PersistentVolume, node: &Node) -> bool {
    let Some(required) = pv
        .spec
        .as_ref()
        .and_then(|s| s.node_affinity.as_ref())
        .and_then(|a| a.required.as_ref())
    else {
        return true;
    };
    required.node_selector_terms.iter().any(|term| {
        if term.match_fields.as_ref().is_some_and(|f| !f.is_empty()) {
            return false;
        }
        let Some(expressions) = term.match_expressions.as_ref().filter(|e| !e.is_empty()) else {
            return false;
        };
        expressions.iter().all(|e| {
            let value = node.metadata.labels.as_ref().and_then(|l| l.get(&e.key));
            let values = e.values.as_deref().unwrap_or_default();
            match e.operator.as_str() {
                "In" => value.is_some_and(|v| values.contains(v)),
                "NotIn" => value.is_none_or(|v| !values.contains(v)),
                "Exists" => value.is_some(),
                "DoesNotExist" => value.is_none(),
                "Gt" | "Lt" if values.len() == 1 => value
                    .and_then(|v| v.parse::<i64>().ok())
                    .zip(values[0].parse::<i64>().ok())
                    .is_some_and(|(a, b)| if e.operator == "Gt" { a > b } else { a < b }),
                _ => false,
            }
        })
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn honors_csi_key_and_every_expression() {
        let mut node: Node = serde_json::from_value(serde_json::json!({"metadata":{"labels":{"localreplica.csi.hann.in/node":"b","zone":"east"}}})).unwrap();
        let pv = serde_json::from_value(serde_json::json!({"spec":{"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"localreplica.csi.hann.in/node","operator":"In","values":["a","b"]},{"key":"zone","operator":"In","values":["east"]}]}]}}}})).unwrap();
        assert!(admits(&pv, &node));
        node.metadata
            .labels
            .as_mut()
            .unwrap()
            .insert("zone".into(), "west".into());
        assert!(!admits(&pv, &node));
    }
}
