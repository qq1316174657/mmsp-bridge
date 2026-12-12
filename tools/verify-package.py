from pathlib import Path
import os
import json
import subprocess
import tempfile
import zipfile

root = Path(__file__).resolve().parent.parent
extracted = Path(tempfile.mkdtemp(prefix='mmsp-installed-check-'))
manifest = json.loads((root / 'plugin.json').read_text())
with zipfile.ZipFile(root / 'packages' / f"{manifest['id']}_{manifest['version']}.zip") as archive:
    archive.extractall(extracted)
env = os.environ.copy()
env['MMSP_RUNTIME_ENTRY'] = str(extracted / 'dist/main.js')
subprocess.run(['node', '--test', '--test-timeout=15000', 'tools/rpc.test.mjs'], cwd=root, env=env, check=True)
print('Extracted installation artifact verified without runtime node_modules:', extracted)
