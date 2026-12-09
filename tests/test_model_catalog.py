"""Regression for choosing an old CLI that hides the desktop account catalog."""
from pathlib import Path

from shlumstreet import codex


def test_desktop_runtime_precedes_npm_and_preserves_explicit_override(tmp_path, monkeypatch):
    local=tmp_path/'local'
    roaming=tmp_path/'roaming'
    desktop=local/'OpenAI/Codex/bin/active/codex.exe'
    npm=roaming/'npm/node_modules/@openai/codex/node_modules/@openai/codex-win32-x64/vendor/windows/bin/codex.exe'
    for path in (desktop,npm):
        path.parent.mkdir(parents=True,exist_ok=True)
        path.touch()
    monkeypatch.setenv('LOCALAPPDATA',str(local))
    monkeypatch.setenv('APPDATA',str(roaming))
    monkeypatch.delenv('SHLUM_CODEX_PATH',raising=False)
    monkeypatch.setattr(codex.shutil,'which',lambda name:str(desktop) if name=='codex.exe' else None)
    assert Path(codex.executable())==desktop
    monkeypatch.setenv('SHLUM_CODEX_PATH',str(npm))
    assert Path(codex.executable())==npm
    monkeypatch.delenv('SHLUM_CODEX_PATH')
    monkeypatch.setattr(codex.shutil,'which',lambda name:None)
    assert Path(codex.executable())==desktop
