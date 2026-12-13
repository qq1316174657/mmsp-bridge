import hashlib
import json
from pathlib import Path
import sys
import re
import zipfile
import jsonschema

root = Path(__file__).resolve().parent.parent
out = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else root / 'packages'
out.mkdir(parents=True, exist_ok=True)
manifest = json.loads((root / 'plugin.json').read_text())
schema = json.loads((root / 'tools/plugin.schema.json').read_text())
jsonschema.Draft202012Validator(schema).validate(manifest)
version = manifest['version']
lock = json.loads((root / 'package-lock.json').read_text())
if any(meta['version'] != version for meta in [json.loads((root / 'package.json').read_text()), lock, lock['packages']['']]):
    raise RuntimeError('Package and manifest versions do not match')
page = (root / 'src/pages/config.html').read_bytes()
if page != (root / 'dist/pages/config.html').read_bytes() or version.encode() not in page:
    raise RuntimeError('Build the current settings page before packaging')
if version not in (root / 'dist/main.js').read_text():
    raise RuntimeError('Runtime version missing from the build')
refs = [manifest['runtime']['entry'], manifest['contributes']['configPage']]
refs += [entry['page'] for entry in manifest['contributes']['uiEntries']]
refs += [entry['inputSchema'] for entry in manifest['contributes']['tools']]
for rel in refs:
    if not (root / rel).is_file():
        raise RuntimeError(f'Missing manifest resource: {rel}')

runtime_files = [root / 'plugin.json', root / 'LICENSE', root / 'THIRD-PARTY-NOTICES.txt']
for directory in ['dist', 'schemas']:
    runtime_files.extend(sorted((root / directory).rglob('*')))
source_files = runtime_files + [root / name for name in ['package.json', 'package-lock.json', 'tsconfig.json', 'build.mjs']]
for directory in ['src', 'tools']:
    source_files.extend(sorted((root / directory).rglob('*')))

for suffix, files in [('', runtime_files), ('-source', source_files)]:
    dest = out / f"{manifest['id']}_{manifest['version']}{suffix}.zip"
    unique = {}
    for path in files:
        if path.is_dir():
            continue
        if not path.is_file() or path.is_symlink():
            raise RuntimeError(f'Invalid package file: {path.name}')
        rel = path.relative_to(root).as_posix()
        if len(rel) > 200 or len(Path(rel).parts) > 8 or any(p in ['.', '..', ''] for p in rel.split('/')):
            raise RuntimeError(f'Unsafe package path: {rel}')
        if rel.lower() in unique:
            raise RuntimeError(f'Duplicate path: {rel}')
        data = path.read_bytes()
        if len(data) > 4 * 1024 * 1024:
            raise RuntimeError(f'Oversized package file: {rel}')
        if re.search(rb'ep_[A-Za-z0-9_-]{32,}', data):
            raise RuntimeError(f'Credential marker found: {rel}')
        unique[rel.lower()] = (rel, data)
    if len(unique) > 512 or sum(len(data) for _, data in unique.values()) > 32 * 1024 * 1024:
        raise RuntimeError('Package limit exceeded')
    with zipfile.ZipFile(dest, 'w', compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for rel, data in sorted(unique.values()):
            archive.writestr(rel, data)
    with zipfile.ZipFile(dest) as archive:
        assert archive.testzip() is None
        assert 'plugin.json' in archive.namelist()
    if dest.stat().st_size > 16 * 1024 * 1024:
        raise RuntimeError('Archive size limit exceeded')
    print(f'{dest.name}: {dest.stat().st_size} bytes, {len(unique)} files, SHA256 {hashlib.sha256(dest.read_bytes()).hexdigest()}')
print('Manifest schema, resource references, ZIP integrity, path/size and credential scans passed.')
