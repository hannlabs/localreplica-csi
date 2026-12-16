#!/usr/bin/env python3
"""Render complete LocalReplica install resources offline. Does not contact Kubernetes."""
import argparse, base64, json, subprocess
from pathlib import Path
import yaml

p = argparse.ArgumentParser()
p.add_argument('--binary', type=Path, required=True)
p.add_argument('--image', required=True)
p.add_argument('--tls-directory', type=Path)
p.add_argument(
    '--monitoring',
    action='store_true',
    help='include optional ServiceMonitor and PrometheusRule (requires Prometheus Operator)',
)
p.add_argument(
    '--automatic-failover',
    action='store_true',
    help='opt in to rollback and same-PVC automatic recovery; requires at least two copies',
)
p.add_argument(
    '--node-not-ready-timeout-seconds',
    type=int,
    default=300,
    help='continuous Kubernetes NotReady/Unknown duration before node abandonment',
)
p.add_argument('--replicas', type=int, default=2)
p.add_argument(
    '--webhook-tls-secret',
    help='mount a Kubernetes TLS Secret (tls.crt/tls.key) at /webhook-certs to enable the primary-placement MutatingAdmissionWebhook',
)
p.add_argument(
    '--webhook-cert-manager-ca',
    help='cert-manager.io/inject-ca-from annotation value (<namespace>/<certificate>) for MutatingWebhookConfiguration',
)
a = p.parse_args()

if not 1 <= a.replicas <= 64:
    p.error('replicas must be 1..64')
if a.automatic_failover and a.replicas < 2:
    p.error('automatic failover requires replicas>=2')
if not 10 <= a.node_not_ready_timeout_seconds <= 86400:
    p.error('node timeout must be 10..86400 seconds')
if a.replicas > 1 and not a.tls_directory:
    p.error('multiple copies require a directory of node certificates')

items = list(yaml.safe_load_all(Path(__file__).with_name('install.yaml').read_text()))
crd = json.loads(subprocess.check_output([str(a.binary.resolve()), 'crd']))
items.insert(1, crd)

files = {}
if a.tls_directory:
    files = {
        f.name: f
        for f in a.tls_directory.iterdir()
        if f.is_file() and (f.name == 'ca.pem' or f.suffix in ('.pem', '.key')) and f.name != 'ca.key'
    }
    if 'ca.pem' not in files:
        p.error('TLS directory requires ca.pem')
    for name in files:
        if name.endswith('.pem') and name != 'ca.pem' and name[:-4] + '.key' not in files:
            p.error('missing key for ' + name)
    items.insert(
        2,
        {
            'apiVersion': 'v1',
            'kind': 'Secret',
            'metadata': {'name': 'localreplica-node-tls', 'namespace': 'localreplica-system'},
            'type': 'Opaque',
            'data': {name: base64.b64encode(f.read_bytes()).decode() for name, f in files.items()},
        },
    )

webhook_from_dir = 'webhook.pem' in files and 'webhook.key' in files
webhook_enabled = bool(a.webhook_tls_secret) or webhook_from_dir
if a.webhook_cert_manager_ca and not webhook_enabled:
    p.error('--webhook-cert-manager-ca requires --webhook-tls-secret or webhook.pem/webhook.key in --tls-directory')
if a.webhook_tls_secret and not a.webhook_cert_manager_ca and 'ca.pem' not in files:
    p.error('--webhook-tls-secret requires --webhook-cert-manager-ca or --tls-directory with ca.pem')

for item in items:
    if item['kind'] in ('Deployment', 'DaemonSet'):
        spec = item['spec']['template']['spec']
        container = spec['containers'][0]
        container['image'] = a.image
        if item['kind'] == 'Deployment':
            next(e for e in container['env'] if e['name'] == 'LOCALREPLICA_DEFAULT_REPLICAS')['value'] = str(a.replicas)
            if webhook_enabled:
                container['env'].append({'name': 'LOCALREPLICA_WEBHOOK_LISTEN', 'value': '0.0.0.0:9443'})
                if a.webhook_tls_secret:
                    spec['volumes'].append({
                        'name': 'webhook-tls',
                        'secret': {'secretName': a.webhook_tls_secret, 'defaultMode': 256},
                    })
                    container['env'].append({'name': 'LOCALREPLICA_WEBHOOK_TLS_DIR', 'value': '/webhook-certs'})
                    container['volumeMounts'].append({
                        'name': 'webhook-tls',
                        'mountPath': '/webhook-certs',
                        'readOnly': True,
                    })
                else:
                    container['env'].append({'name': 'LOCALREPLICA_WEBHOOK_TLS_DIR', 'value': '/certs'})
        if a.tls_directory:
            spec['volumes'].append({'name': 'tls', 'secret': {'secretName': 'localreplica-node-tls', 'defaultMode': 256}})
            container.setdefault('env', []).append({'name': 'LOCALREPLICA_TLS_DIR', 'value': '/certs'})
            container['volumeMounts'].append({'name': 'tls', 'mountPath': '/certs', 'readOnly': True})
        if item['kind'] == 'DaemonSet':
            # Pod IP is routable in a normal cluster. Replica peers use node InternalIP;
            # hostNetwork makes the authenticated endpoint reachable at that identity.
            spec['hostNetwork'] = True
            spec['dnsPolicy'] = 'ClusterFirstWithHostNet'
    if item['kind'] == 'StorageClass':
        item['parameters'] = {'replicaIntervalSeconds': '30'}
        if a.automatic_failover:
            item['parameters'].update({
                'failover': 'automatic',
                'dataLossAcknowledgement': 'rollback-to-complete-replica',
                'maxCheckpointAgeSeconds': str(max(900, a.node_not_ready_timeout_seconds + 120)),
                'nodeNotReadyTimeoutSeconds': str(a.node_not_ready_timeout_seconds),
            })

if webhook_enabled:
    webhook_meta = {'name': 'localreplica-pod-placement'}
    client_config = {
        'service': {
            'name': 'localreplica-webhook',
            'namespace': 'localreplica-system',
            'path': '/mutate-pods',
            'port': 443,
        }
    }
    if a.webhook_cert_manager_ca:
        webhook_meta['annotations'] = {'cert-manager.io/inject-ca-from': a.webhook_cert_manager_ca}
    elif 'ca.pem' in files:
        client_config['caBundle'] = base64.b64encode(files['ca.pem'].read_bytes()).decode()
    items.append({
        'apiVersion': 'admissionregistration.k8s.io/v1',
        'kind': 'MutatingWebhookConfiguration',
        'metadata': webhook_meta,
        'webhooks': [
            {
                'name': 'pod-placement.localreplica.csi.hann.in',
                'admissionReviewVersions': ['v1'],
                'sideEffects': 'None',
                'failurePolicy': 'Ignore',
                'reinvocationPolicy': 'IfNeeded',
                'timeoutSeconds': 3,
                'matchPolicy': 'Equivalent',
                'namespaceSelector': {
                    'matchExpressions': [
                        {
                            'key': 'kubernetes.io/metadata.name',
                            'operator': 'NotIn',
                            'values': [
                                'kube-system',
                                'kube-public',
                                'kube-node-lease',
                                'localreplica-system',
                                'localreplica',
                            ],
                        }
                    ]
                },
                'rules': [
                    {
                        'apiGroups': [''],
                        'apiVersions': ['v1'],
                        'operations': ['CREATE'],
                        'resources': ['pods'],
                        'scope': 'Namespaced',
                    }
                ],
                'clientConfig': client_config,
            }
        ],
    })

if a.monitoring:
    items.extend(yaml.safe_load_all(Path(__file__).with_name('monitoring').joinpath('service-monitor.yaml').read_text()))
    items.append({
        'apiVersion': 'monitoring.coreos.com/v1',
        'kind': 'PrometheusRule',
        'metadata': {
            'name': 'localreplica-csi',
            'namespace': 'localreplica-system',
            'labels': {'app.kubernetes.io/part-of': 'localreplica-csi'},
        },
        'spec': yaml.safe_load(Path(__file__).with_name('monitoring').joinpath('alerts.yaml').read_text()),
    })

print(json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': items}, indent=2))
