#!/usr/bin/env python3
"""Read pipeline objects only; never retrieve Kubernetes Secrets."""
import argparse
import datetime
import hashlib
import json
import pathlib
import shlex
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--kubectl', default='kubectl')
    parser.add_argument('--namespace', required=True)
    parser.add_argument('--prefix', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    command = shlex.split(args.kubectl)
    objects = []
    pod_images = []
    kinds = ['deployments', 'rayclusters', 'configmaps', 'services',
             'networkpolicies', 'roles', 'rolebindings', 'serviceaccounts',
             'clusterroles', 'clusterrolebindings']
    for kind in kinds:
        scope = [] if kind.startswith('cluster') else ['-n', args.namespace]
        result = json.loads(subprocess.check_output(
            command + scope + ['get', kind, '-o', 'json'], text=True))
        for obj in result['items']:
            name = obj['metadata']['name']
            if not name.startswith(args.prefix) and name != 'k12-data-pipeline':
                continue
            metadata = obj['metadata']
            obj['metadata'] = {key: metadata[key] for key in
                               ('name', 'namespace', 'labels') if key in metadata}
            obj.pop('status', None)
            # Inline credentials are not part of a shareable runtime contract.
            reject_inline_credentials(obj)
            objects.append(obj)
    pods = json.loads(subprocess.check_output(
        command + ['-n', args.namespace, 'get', 'pods', '-o', 'json'], text=True))
    for pod in pods['items']:
        if pod['metadata']['name'].startswith(args.prefix):
            pod_images.append({'pod': pod['metadata']['name'], 'containers': [
                {key: c.get(key) for key in ('name', 'image', 'imageID', 'ready')}
                for c in pod['status'].get('containerStatuses', [])]})
    snapshot = {'captured_at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
                'namespace': args.namespace, 'prefix': args.prefix,
                'objects': objects, 'pod_images': pod_images,
                'secrets_exported': False}
    output = pathlib.Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2) + '\n')
    output.chmod(0o600)
    print(json.dumps({'output': str(output), 'objects': len(objects),
                      'sha256': hashlib.sha256(output.read_bytes()).hexdigest()}))


def reject_inline_credentials(value):
    if isinstance(value, dict):
        name = str(value.get('name', '')).upper()
        if 'value' in value and any(word in name for word in
                                   ('PASSWORD', 'TOKEN', 'ACCESS_KEY', 'SECRET_KEY')):
            if value['value']:
                raise RuntimeError(f'Inline credential refused: {name}')
        for child in value.values():
            reject_inline_credentials(child)
    elif isinstance(value, list):
        for child in value:
            reject_inline_credentials(child)


if __name__ == '__main__':
    main()
