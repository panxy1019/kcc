#!/usr/bin/env python3
"""Compare an offline Helm render with audited live runtime fields; never apply."""
import argparse
import difflib
import json
import pathlib

import yaml


def pod_contract(spec):
    containers = {}
    for container in spec.get('containers', []):
        env = {}
        for entry in container.get('env', []):
            entry = dict(entry)
            name = entry.pop('name')
            entry.get('valueFrom', {}).get('fieldRef', {}).pop('apiVersion', None)
            env[name] = entry
        mounts = {v['name']: {k: value for k, value in v.items() if k != 'name'}
                  for v in container.get('volumeMounts', [])}
        probe = container.get('readinessProbe', {})
        readiness = {key: probe[key] for key in ('exec', 'httpGet') if key in probe}
        if 'httpGet' in readiness:
            readiness['httpGet'].pop('scheme', None)
        if probe:
            readiness['timeoutSeconds'] = probe.get('timeoutSeconds', 1)
            readiness['initialDelaySeconds'] = probe.get('initialDelaySeconds', 0)
            readiness['periodSeconds'] = probe.get('periodSeconds', 10)
        containers[container['name']] = {
            'image': container['image'], 'resources': container.get('resources', {}),
            'command': container.get('command', []), 'args': container.get('args', []),
            'env': env, 'mounts': mounts, 'readiness': readiness,
            'securityContext': container.get('securityContext', {}),
        }
    volumes = {}
    for volume in spec.get('volumes', []):
        value = {k: v for k, v in volume.items() if k != 'name'}
        value.get('configMap', {}).pop('defaultMode', None)
        volumes[volume['name']] = value
    return {'containers': containers, 'volumes': volumes,
            'serviceAccountName': spec.get('serviceAccountName'),
            'imagePullSecrets': spec.get('imagePullSecrets', []),
            'nodeSelector': spec.get('nodeSelector', {}),
            'schedulerName': spec.get('schedulerName', 'default-scheduler'),
            'affinity': spec.get('affinity') or {}, 'tolerations': spec.get('tolerations') or []}


def contract(obj):
    spec = obj.get('spec', {})
    kind = obj['kind']
    if kind == 'Deployment':
        return {'replicas': spec['replicas'], 'pod': pod_contract(spec['template']['spec'])}
    if kind == 'RayCluster':
        return {'rayVersion': spec['rayVersion'],
                'enableInTreeAutoscaling': spec.get('enableInTreeAutoscaling'),
                'head': {'rayStartParams': spec['headGroupSpec']['rayStartParams'],
                         'pod': pod_contract(spec['headGroupSpec']['template']['spec'])},
                'workers': {w['groupName']: {
                    key: w.get(key) for key in ('replicas', 'minReplicas', 'maxReplicas', 'rayStartParams')
                } | {'pod': pod_contract(w['template']['spec'])}
                    for w in spec['workerGroupSpecs']}}
    if kind == 'ConfigMap':
        data = {}
        for key, value in obj.get('data', {}).items():
            if key.endswith('.json'):
                data[key] = json.loads(value)
            elif key.endswith('.yaml'):
                data[key] = yaml.safe_load(value)
            else:
                data[key] = value
        return data
    if kind == 'Service':
        return {'type': spec.get('type', 'ClusterIP'), 'selector': spec.get('selector'),
                'ports': [{key: p[key] for key in ('name', 'port', 'targetPort', 'nodePort') if key in p}
                          for p in spec['ports']]}
    value = {key: obj[key] for key in ('rules', 'roleRef', 'subjects', 'spec') if key in obj}
    for rule in value.get('rules', []):
        for key in ('apiGroups', 'resources', 'verbs', 'resourceNames'):
            if key in rule:
                rule[key] = sorted(rule[key])
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--snapshot', required=True)
    parser.add_argument('--rendered', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    snapshot = json.loads(pathlib.Path(args.snapshot).read_text())
    rendered = [o for o in yaml.safe_load_all(pathlib.Path(args.rendered).read_text()) if o]
    live = {(o['kind'], o['metadata']['name']): o for o in snapshot['objects']}
    desired = {(o['kind'], o['metadata']['name']): o for o in rendered}
    comparisons = []
    for key in sorted(live.keys() & desired.keys()):
        a, b = contract(live[key]), contract(desired[key])
        differences = list(difflib.unified_diff(
            json.dumps(a, ensure_ascii=False, sort_keys=True, indent=2).splitlines(),
            json.dumps(b, ensure_ascii=False, sort_keys=True, indent=2).splitlines(),
            fromfile='live', tofile='rendered', lineterm='')) if a != b else []
        comparisons.append({'kind': key[0], 'name': key[1],
                            'match': a == b, 'diff': differences})
    result = {'captured_at': snapshot['captured_at'],
              'scope': 'runtime fields; excludes API defaults/status and metadata, not an apply plan',
              'comparisons': comparisons,
              'live_only': sorted(live.keys() - desired.keys()),
              'rendered_only': sorted(desired.keys() - live.keys())}
    pathlib.Path(args.output).write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps({'compared': len(comparisons),
                      'matched': sum(x['match'] for x in comparisons),
                      'different': sum(not x['match'] for x in comparisons),
                      'live_only': result['live_only'], 'rendered_only': result['rendered_only']}))


if __name__ == '__main__':
    main()
