"""Build the no-key native D/U acceptance package from explicit source paths."""
from pathlib import Path
import hashlib,json,shutil,zipfile

def build():
    src=Path(__file__).resolve().parent;project=src.parents[1]
    out=project/'outputs/database_difficulty_h0_20261116_r3';stage=out/'package';stage.mkdir(exist_ok=True)
    for f in src.glob('*.py'):shutil.copy2(f,stage/f.name)
    runtime=project/'outputs/database_formal_first_ready_20261114_r5/package/runtime'
    for f in runtime.rglob('*.py'):
        target=stage/'runtime'/f.relative_to(runtime);target.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(f,target)
    history=project/'outputs/database_formal_live_B06_20261115_r5/HISTORY_1304_EVIDENCE.json'
    shutil.copy2(history,stage/history.name)
    manifest={str(f.relative_to(stage)):hashlib.sha256(f.read_bytes()).hexdigest() for f in stage.rglob('*') if f.is_file() and f.name!='PACKAGE_MANIFEST.json'}
    (stage/'PACKAGE_MANIFEST.json').write_text(json.dumps(manifest,indent=2)+'\n')
    archive=out/'h0_du_native_r3.zip'
    with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
        for f in stage.rglob('*'):
            if f.is_file():z.write(f,'h0-du-native-r3/'+str(f.relative_to(stage)))
    print(json.dumps({'archive':str(archive),'sha256':hashlib.sha256(archive.read_bytes()).hexdigest(),'bytes':archive.stat().st_size,'source_files':len(manifest)}))
if __name__=='__main__':build()
