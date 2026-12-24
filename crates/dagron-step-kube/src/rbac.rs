//! What each class's ServiceAccount may do: the verbs its operations use,
//! and nothing else.
//!
//! The chart grants these from `terraform/charts/dagron/files/action-rbac.yaml`
//! (`actions.rbac`): a Role in each namespace an action may act in for the
//! three workload classes, and a ClusterRole for `k8s.cordon-drain`, whose
//! node and pods are in no one namespace. This crate's tests hold the file
//! to this table (`the_chart_grants_each_class_exactly_its_verbs`), and the
//! table to the calls each class's operations make against a fake cluster
//! (`each_class_calls_only_what_its_role_grants_and_uses_all_of_it`).

use crate::with::Class;

/// `(apiGroup, resource, verb)`.
pub type Grant = (&'static str, &'static str, &'static str);

/// Whether a class's Role is namespaced or cluster-wide.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    Namespace,
    Cluster,
}

impl Scope {
    pub fn as_str(self) -> &'static str {
        match self {
            Scope::Namespace => "Namespace",
            Scope::Cluster => "Cluster",
        }
    }
}

pub fn scope(class: Class) -> Scope {
    match class {
        Class::CordonDrain => Scope::Cluster,
        _ => Scope::Namespace,
    }
}

/// Each class's grants.
pub fn grants(class: Class) -> &'static [Grant] {
    match class {
        // Read the workload, patch its template's restart annotation (and the
        // dry run of that); read the budgets for `pdb_headroom`.
        Class::Restart => &[
            ("apps", "deployments", "get"),
            ("apps", "deployments", "patch"),
            ("apps", "statefulsets", "get"),
            ("apps", "statefulsets", "patch"),
            ("apps", "daemonsets", "get"),
            ("apps", "daemonsets", "patch"),
            ("policy", "poddisruptionbudgets", "list"),
        ],
        // Read the workload; write replicas only through the scale
        // subresource, which cannot touch the template; read the HPAs.
        Class::Scale => &[
            ("apps", "deployments", "get"),
            ("apps", "deployments/scale", "patch"),
            ("apps", "statefulsets", "get"),
            ("apps", "statefulsets/scale", "patch"),
            ("autoscaling", "horizontalpodautoscalers", "list"),
        ],
        // Read the Deployment and its ReplicaSets; patch its template.
        Class::Rollback => &[
            ("apps", "deployments", "get"),
            ("apps", "deployments", "patch"),
            ("apps", "replicasets", "list"),
        ],
        // Read and cordon the node, see the other nodes, list the node's
        // pods, evict them (the Eviction API, which budgets hold), and read
        // the budgets. No `delete` on pods: an eviction is the only way out.
        Class::CordonDrain => &[
            ("", "nodes", "get"),
            ("", "nodes", "list"),
            ("", "nodes", "patch"),
            ("", "pods", "list"),
            ("", "pods/eviction", "create"),
            ("policy", "poddisruptionbudgets", "list"),
        ],
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::path::Path;

    use super::*;

    /// The chart's file: in this tree at `terraform/charts/dagron`, in the
    /// public mirror at `charts/dagron`.
    fn chart_file() -> String {
        let module = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        for chart in ["terraform/charts/dagron", "charts/dagron"] {
            let path = module.join(chart).join("files/action-rbac.yaml");
            if path.is_file() {
                return std::fs::read_to_string(path).unwrap();
            }
        }
        panic!("files/action-rbac.yaml is in neither chart path; did it move?");
    }

    #[test]
    fn the_chart_grants_each_class_exactly_its_verbs() {
        let doc: serde_yaml::Value = serde_yaml::from_str(&chart_file()).unwrap();
        let map = doc.as_mapping().unwrap();
        assert_eq!(
            map.len(),
            Class::ALL.len(),
            "one entry per class, and no other"
        );
        for class in Class::ALL {
            let def = &doc[class.as_str()];
            assert_eq!(
                def["serviceAccount"].as_str(),
                Some(class.service_account().as_str())
            );
            assert_eq!(
                def["scope"].as_str(),
                Some(scope(*class).as_str()),
                "{}",
                class.as_str()
            );
            let mut granted = BTreeSet::new();
            for rule in def["rules"].as_sequence().unwrap() {
                let rule = rule.as_mapping().unwrap();
                for key in rule.keys() {
                    // No resourceNames, nonResourceURLs or anything else a
                    // reader of this lint would have to judge.
                    assert!(
                        ["apiGroups", "resources", "verbs"].contains(&key.as_str().unwrap()),
                        "{}: a rule has {key:?}",
                        class.as_str()
                    );
                }
                let list = |k: &str| -> Vec<String> {
                    rule[k]
                        .as_sequence()
                        .unwrap()
                        .iter()
                        .map(|v| v.as_str().unwrap().to_string())
                        .collect()
                };
                for g in list("apiGroups") {
                    for r in list("resources") {
                        for v in list("verbs") {
                            assert!(
                                ![&g, &r, &v].iter().any(|s| s.contains('*')),
                                "{}: a wildcard",
                                class.as_str()
                            );
                            granted.insert((g.clone(), r.clone(), v));
                        }
                    }
                }
            }
            let want: BTreeSet<(String, String, String)> = grants(*class)
                .iter()
                .map(|(g, r, v)| (g.to_string(), r.to_string(), v.to_string()))
                .collect();
            assert_eq!(
                granted,
                want,
                "{}: the chart's rules are not the class's verbs",
                class.as_str()
            );
        }
    }

    /// The chart's admission policies (`templates/actions-rbac.yaml`), as
    /// text: their field lists are read out of it.
    fn chart_template() -> String {
        let module = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        for chart in ["terraform/charts/dagron", "charts/dagron"] {
            let path = module.join(chart).join("templates/actions-rbac.yaml");
            if path.is_file() {
                return std::fs::read_to_string(path).unwrap();
            }
        }
        panic!("templates/actions-rbac.yaml is in neither chart path; did it move?");
    }

    /// The quoted names of the template's `{{- $<var> := list "a" "b" }}`.
    fn template_list(text: &str, var: &str) -> Vec<String> {
        let head = format!("{{{{- ${var} := list ");
        let line = text
            .lines()
            .map(str::trim)
            .find_map(|l| l.strip_prefix(head.as_str()))
            .unwrap_or_else(|| panic!("the template has no `{head}...` line"));
        line.split('"')
            .skip(1)
            .step_by(2)
            .map(str::to_string)
            .collect()
    }

    /// A Deserializer that answers nothing and keeps the field names a
    /// struct's `Deserialize` hands to `deserialize_struct`: every field the
    /// type knows, from k8s-openapi itself, with no value to build.
    struct FieldNames<'a>(&'a mut Vec<&'static str>);

    impl<'de> serde::Deserializer<'de> for FieldNames<'_> {
        type Error = serde::de::value::Error;

        fn deserialize_any<V: serde::de::Visitor<'de>>(
            self,
            _: V,
        ) -> Result<V::Value, Self::Error> {
            Err(serde::de::Error::custom("not a struct"))
        }

        fn deserialize_struct<V: serde::de::Visitor<'de>>(
            self,
            _: &'static str,
            fields: &'static [&'static str],
            _: V,
        ) -> Result<V::Value, Self::Error> {
            self.0.extend_from_slice(fields);
            Err(serde::de::Error::custom("fields read"))
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct map enum identifier ignored_any
        }
    }

    fn field_names<T: serde::de::DeserializeOwned>() -> BTreeSet<&'static str> {
        let mut names = Vec::new();
        let _ = T::deserialize(FieldNames(&mut names));
        assert!(!names.is_empty(), "{}", std::any::type_name::<T>());
        names.into_iter().collect()
    }

    /// Each field of `ty` (k8s-openapi's) is held by the policy (`held`) or
    /// named free on purpose (`free`), never both, and neither list names a
    /// field the type does not have. A field a k8s-openapi upgrade brings
    /// fails here until it is put on one side.
    fn classify(
        ty: &str,
        fields: &BTreeSet<&'static str>,
        held: &BTreeSet<String>,
        free: &[(&str, &str)],
    ) {
        let free: BTreeSet<String> = free.iter().map(|(f, _)| f.to_string()).collect();
        for f in fields {
            let (h, x) = (held.contains(*f), free.contains(*f));
            assert!(
                h || x,
                "{ty}.{f} is neither held by the chart's admission policy nor named free in \
                 rbac.rs: decide which"
            );
            assert!(!(h && x), "{ty}.{f} is both held and named free");
        }
        for f in held.iter().chain(free.iter()) {
            assert!(
                fields.contains(f.as_str()),
                "{ty} has no field {f}: a stale entry"
            );
        }
    }

    #[test]
    fn every_field_is_held_or_said_free() {
        use k8s_openapi::api::apps::v1::{DaemonSetSpec, DeploymentSpec, StatefulSetSpec};
        use k8s_openapi::api::core::v1::{Container, NodeSpec, PodSpec};
        let t = chart_template();
        let held = |var: &str| -> BTreeSet<String> { template_list(&t, var).into_iter().collect() };
        // A field held by a rule of its own: the rule's text must be there.
        let own = |pairs: &[(&str, &str)]| -> BTreeSet<String> {
            pairs
                .iter()
                .map(|(f, snippet)| {
                    assert!(t.contains(snippet), "the rule for {f} ({snippet}) is gone");
                    f.to_string()
                })
                .collect()
        };

        // The drain may change spec.unschedulable: its change.
        classify(
            "NodeSpec",
            &field_names::<NodeSpec>(),
            &held("drainNodeSpecHeld"),
            &[("unschedulable", "the cordon itself")],
        );

        // A rollback changes the template; the Deployment's own spec is held.
        let mut deployment = held("rollbackDeploymentSpecHeld");
        deployment.extend(own(&[("template", "object.spec.template.spec")]));
        classify(
            "DeploymentSpec",
            &field_names::<DeploymentSpec>(),
            &deployment,
            &[],
        );

        // A restart changes the template's restartedAt alone; each kind's
        // own spec is held, by the rules of its kind.
        let restart_template = own(&[(
            "template",
            "object.spec.template.spec == oldObject.spec.template.spec",
        )]);
        for (kind, fields) in [
            ("Deployment", field_names::<DeploymentSpec>()),
            ("StatefulSet", field_names::<StatefulSetSpec>()),
            ("DaemonSet", field_names::<DaemonSetSpec>()),
        ] {
            let var = format!("restart{kind}SpecHeld");
            let ruled = format!("(list \"{kind}\" ${var})");
            assert!(t.contains(&ruled), "no rule ranges over {ruled}");
            let mut spec = held(&var);
            spec.extend(restart_template.iter().cloned());
            classify(&format!("{kind}Spec (restart)"), &fields, &spec, &[]);
        }

        let mut pod = held("rollbackPodSpecHeld");
        pod.extend(own(&[
            ("containers", "object.spec.template.spec.{{ $list }}"),
            (
                "initContainers",
                "range $list := list \"containers\" \"initContainers\"",
            ),
            ("volumes", "object.spec.template.spec.volumes"),
        ]));
        classify(
            "PodSpec",
            &field_names::<PodSpec>(),
            &pod,
            &[
                (
                    "activeDeadlineSeconds",
                    "a time limit; Deployments refuse one anyway",
                ),
                ("restartPolicy", "Always is the only one a Deployment takes"),
                (
                    "terminationGracePeriodSeconds",
                    "how long a pod is given to stop",
                ),
            ],
        );

        let container = own(&[
            ("name", "o.name == c.name"),
            ("securityContext", "c.securityContext"),
            ("volumeMounts", "c.volumeMounts"),
            ("volumeDevices", "c.volumeDevices"),
            ("envFrom", "c.envFrom"),
            ("env", "e.valueFrom"),
            ("ports", "p.hostPort"),
            ("resources", "c.resources.claims"),
        ]);
        classify(
            "Container",
            &field_names::<Container>(),
            &container,
            &[
                // What a rollback is for: the code a container runs, and how.
                ("image", "the revision's image"),
                ("imagePullPolicy", "when the image is pulled"),
                ("command", "the revision's command"),
                ("args", "the revision's args"),
                ("workingDir", "where the command runs"),
                // Probes and hooks run in the container, as its command does.
                ("livenessProbe", "runs in the container"),
                ("readinessProbe", "runs in the container"),
                ("startupProbe", "runs in the container"),
                ("lifecycle", "hooks run in the container"),
                ("resizePolicy", "how a resize restarts it"),
                ("restartPolicy", "an init container as a sidecar or not"),
                ("stdin", "the container's own terminal"),
                ("stdinOnce", "the container's own terminal"),
                ("tty", "the container's own terminal"),
                ("terminationMessagePath", "where it writes its last words"),
                ("terminationMessagePolicy", "where it writes its last words"),
            ],
        );
    }

    #[test]
    fn only_the_drain_reaches_beyond_a_namespace_and_none_deletes() {
        for class in Class::ALL {
            for (_, resource, verb) in grants(*class) {
                assert_ne!(*verb, "delete", "{}: {resource}", class.as_str());
                assert!(!["secrets", "configmaps", "serviceaccounts"].contains(resource));
                if scope(*class) == Scope::Namespace {
                    assert!(
                        !["nodes", "pods/eviction"].contains(resource),
                        "{}",
                        class.as_str()
                    );
                }
            }
        }
    }
}
