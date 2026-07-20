from pathlib import Path
import ast
src = Path(r'e:\Program\SelfProgram\아신테크\asintech(Github_Action, 배포 폴더)\Google Colab.txt').read_text(encoding='utf-8')
lines = src.splitlines()
filtered = []
for ln in lines:
    if ln.startswith('!') or ln.startswith('%') or ln.startswith('# @title'):
        continue
    filtered.append(ln)
code = '\n'.join(filtered)
ast.parse(code)
print('syntax_ok')
