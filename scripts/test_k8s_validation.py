import glob
import sys
import yaml

def main():
    manifest_files = sorted(glob.glob("k8s/*.yaml"))
    print(f"Discovered {len(manifest_files)} manifest files:")
    all_docs = []
    errors = []
    warnings = []

    for file_path in manifest_files:
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                docs = list(yaml.safe_load_all(f))
                print(f"  [OK] {file_path}: {len(docs)} document(s)")
                for idx, doc in enumerate(docs):
                    if doc is None:
                        continue
                    doc["_source_file"] = file_path
                    doc["_doc_idx"] = idx
                    all_docs.append(doc)
        except Exception as e:
            errors.append(f"YAML parsing error in {file_path}: {e}")

    print(f"\nTotal parsed Kubernetes documents: {len(all_docs)}")

    # 1. Namespaces and Metadata
    for doc in all_docs:
        f = doc["_source_file"]
        kind = doc.get("kind", "UNKNOWN")
        name = doc.get("metadata", {}).get("name", "UNKNOWN")
        namespace = doc.get("metadata", {}).get("namespace")
        if kind == "Namespace":
            if name != "finflow":
                errors.append(f"{f} Namespace resource name '{name}' != 'finflow'")
        else:
            if namespace != "finflow":
                errors.append(f"{f} {kind}/{name}: namespace '{namespace}' != 'finflow'")

    # 2. Collect ConfigMaps and Secrets
    configmaps = {}
    secrets = {}
    for doc in all_docs:
        kind = doc.get("kind")
        name = doc.get("metadata", {}).get("name")
        if kind == "ConfigMap":
            configmaps[name] = set(doc.get("data", {}).keys())
        elif kind == "Secret":
            keys = set(doc.get("stringData", {}).keys()) | set(doc.get("data", {}).keys())
            secrets[name] = keys

    print(f"\nConfigMaps indexed: {list(configmaps.keys())}")
    for cm_name, cm_keys in configmaps.items():
        print(f"  - {cm_name}: {sorted(list(cm_keys))}")
    print(f"Secrets indexed: {list(secrets.keys())}")
    for s_name, s_keys in secrets.items():
        print(f"  - {s_name}: {sorted(list(s_keys))}")

    # 3. Workload validation: Probes, Resources, Env bindings, Volumes
    workload_kinds = ["Deployment", "StatefulSet", "DaemonSet", "Job"]
    for doc in all_docs:
        f = doc["_source_file"]
        kind = doc.get("kind")
        name = doc.get("metadata", {}).get("name")
        if kind in workload_kinds:
            pod_spec = doc.get("spec", {}).get("template", {}).get("spec", {})
            containers = pod_spec.get("containers", [])
            if not containers:
                errors.append(f"{f} {kind}/{name}: no containers defined in pod template")

            for c in containers:
                cname = c.get("name")
                # Resource requests and limits
                res = c.get("resources", {})
                req = res.get("requests", {})
                lim = res.get("limits", {})
                if not req.get("cpu"):
                    errors.append(f"{f} {kind}/{name} container '{cname}': missing resources.requests.cpu")
                if not req.get("memory"):
                    errors.append(f"{f} {kind}/{name} container '{cname}': missing resources.requests.memory")
                if not lim.get("cpu"):
                    errors.append(f"{f} {kind}/{name} container '{cname}': missing resources.limits.cpu")
                if not lim.get("memory"):
                    errors.append(f"{f} {kind}/{name} container '{cname}': missing resources.limits.memory")

                # Health Probes
                lp = c.get("livenessProbe")
                rp = c.get("readinessProbe")
                if not lp:
                    errors.append(f"{f} {kind}/{name} container '{cname}': missing livenessProbe")
                if not rp:
                    errors.append(f"{f} {kind}/{name} container '{cname}': missing readinessProbe")

                # Verify probe path for Spring Boot services
                if cname == "transaction-service":
                    if not rp or rp.get("httpGet", {}).get("path") != "/actuator/health/readiness":
                        errors.append(f"{f} {kind}/{name} container '{cname}': readiness probe path is not /actuator/health/readiness")
                    if not lp or lp.get("httpGet", {}).get("path") != "/actuator/health/liveness":
                        errors.append(f"{f} {kind}/{name} container '{cname}': liveness probe path is not /actuator/health/liveness")
                    if rp and rp.get("httpGet", {}).get("port") != 8080:
                        errors.append(f"{f} {kind}/{name} container '{cname}': readiness probe port is not 8080")
                elif cname == "ledger-service":
                    if not rp or rp.get("httpGet", {}).get("path") != "/actuator/health/readiness":
                        errors.append(f"{f} {kind}/{name} container '{cname}': readiness probe path is not /actuator/health/readiness")
                    if not lp or lp.get("httpGet", {}).get("path") != "/actuator/health/liveness":
                        errors.append(f"{f} {kind}/{name} container '{cname}': liveness probe path is not /actuator/health/liveness")
                    if rp and rp.get("httpGet", {}).get("port") != 8081:
                        errors.append(f"{f} {kind}/{name} container '{cname}': readiness probe port is not 8081")

                # Environment variables
                for env in c.get("env", []):
                    ename = env.get("name")
                    vf = env.get("valueFrom", {})
                    if "configMapKeyRef" in vf:
                        cm_name = vf["configMapKeyRef"].get("name")
                        cm_key = vf["configMapKeyRef"].get("key")
                        if cm_name not in configmaps:
                            errors.append(f"{f} {kind}/{name} container '{cname}' env '{ename}': references unknown ConfigMap '{cm_name}'")
                        elif cm_key not in configmaps[cm_name]:
                            errors.append(f"{f} {kind}/{name} container '{cname}' env '{ename}': key '{cm_key}' not in ConfigMap '{cm_name}'")
                    if "secretKeyRef" in vf:
                        sec_name = vf["secretKeyRef"].get("name")
                        sec_key = vf["secretKeyRef"].get("key")
                        if sec_name not in secrets:
                            errors.append(f"{f} {kind}/{name} container '{cname}' env '{ename}': references unknown Secret '{sec_name}'")
                        elif sec_key not in secrets[sec_name]:
                            errors.append(f"{f} {kind}/{name} container '{cname}' env '{ename}': key '{sec_key}' not in Secret '{sec_name}'")

            # Volumes
            for v in pod_spec.get("volumes", []):
                vname = v.get("name")
                if "configMap" in v:
                    cm_name = v["configMap"].get("name")
                    if cm_name not in configmaps:
                        errors.append(f"{f} {kind}/{name} volume '{vname}': references unknown ConfigMap '{cm_name}'")
                if "secret" in v:
                    sec_name = v["secret"].get("secretName")
                    if sec_name not in secrets:
                        errors.append(f"{f} {kind}/{name} volume '{vname}': references unknown Secret '{sec_name}'")

    # 4. Service Selectors and Ports
    services = [doc for doc in all_docs if doc.get("kind") == "Service"]
    workloads = [doc for doc in all_docs if doc.get("kind") in workload_kinds]

    print(f"\nVerifying {len(services)} Service definitions:")
    for svc in services:
        sname = svc.get("metadata", {}).get("name")
        f = svc["_source_file"]
        selector = svc.get("spec", {}).get("selector", {})
        if not selector:
            errors.append(f"{f} Service '{sname}': has empty selector")
            continue
        
        matched_workloads = []
        for wl in workloads:
            wl_name = wl.get("metadata", {}).get("name")
            pod_labels = wl.get("spec", {}).get("template", {}).get("metadata", {}).get("labels", {})
            if all(pod_labels.get(k) == v for k, v in selector.items()):
                matched_workloads.append((wl_name, wl))

        if not matched_workloads:
            errors.append(f"{f} Service '{sname}': selector {selector} does not match any workload pod template labels")
        else:
            print(f"  [OK] Service '{sname}' matches workload: {[m[0] for m in matched_workloads]}")
            # Port check
            svc_ports = svc.get("spec", {}).get("ports", [])
            for m_name, wl in matched_workloads:
                c_ports = []
                for c in wl.get("spec", {}).get("template", {}).get("spec", {}).get("containers", []):
                    for p in c.get("ports", []):
                        c_ports.append(p.get("containerPort"))
                        if p.get("name"):
                            c_ports.append(p.get("name"))
                for sp in svc_ports:
                    target_port = sp.get("targetPort", sp.get("port"))
                    if target_port not in c_ports:
                        errors.append(f"{f} Service '{sname}' targetPort '{target_port}' not declared in container ports {c_ports} of '{m_name}'")

    # 5. Persistent Volume Claims
    pvcs = {doc.get("metadata", {}).get("name"): doc for doc in all_docs if doc.get("kind") == "PersistentVolumeClaim"}
    print(f"\nPVCs indexed: {list(pvcs.keys())}")
    for doc in all_docs:
        if doc.get("kind") in workload_kinds:
            for v in doc.get("spec", {}).get("template", {}).get("spec", {}).get("volumes", []):
                if "persistentVolumeClaim" in v:
                    claim_name = v["persistentVolumeClaim"].get("claimName")
                    if claim_name not in pvcs:
                        errors.append(f"{doc['_source_file']} references unknown PVC '{claim_name}'")
                    else:
                        print(f"  [OK] Volume '{v.get('name')}' binds to PVC '{claim_name}'")

    # Summary
    print("\n" + "="*60)
    print("VALIDATION SUMMARY")
    print("="*60)
    print(f"Errors count: {len(errors)}")
    print(f"Warnings count: {len(warnings)}")
    for e in errors:
        print(f"  [ERROR] {e}")
    for w in warnings:
        print(f"  [WARN]  {w}")

    if errors:
        sys.exit(1)
    else:
        print("\nALL KUBERNETES MANIFEST CHECKS PASSED EMPIRICALLY!")
        sys.exit(0)

if __name__ == "__main__":
    main()
