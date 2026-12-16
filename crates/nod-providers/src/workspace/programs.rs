//! Python programs executed inside the workspace container,
//! ported behaviorally from upstream `src/providers/docker/
//! command.ts` and `index.ts`. Each program runs as
//! `python3 -I -c <program>` under the per-command supervisor (or
//! directly for the artifact helpers). The host never interprets
//! their internals beyond the documented frame/exit contracts:
//!
//! - `workspace_command_program`: the per-command supervisor
//!   (subreaper, SIGTERM at cancel, SIGKILL at +2 s repeating,
//!   `stop_timeout` at +6 s, byte-cap cancel, descendant kill).
//! - `command_stop_program`: post-mortem stop-checker (SIGKILL
//!   every remaining caller-uid process until none remain or the
//!   10 s deadline passes).
//! - `cli_install_program`: sealed per-CLI install (flock, npm /
//!   pipx / https-url sourcing, optional sha256 pin upstream).
//! - artifact read/write programs: `O_NOFOLLOW` dir-walks with
//!   identity pinning, fsync, and atomic `os.replace` (mode 0600).
//!
//! Two upstream template interpolations are baked in literally:
//! `artifactChunk` is `8388608` and the app-environment pattern /
//! max length are `64` plus the upstream regex source.

use std::sync::OnceLock;

/// Connected-CLI installer (upstream `cliInstallProgram`).
pub const CLI_INSTALL_PROGRAM: &str = r##"import bz2,fcntl,gzip,hashlib,json,lzma,os,shutil,subprocess,sys
prefix=os.path.realpath(sys.argv[1])
cli=json.loads(sys.argv[2])
command=cli['command']
source=cli['source']
executable=prefix+'/bin/'+command
lock=os.open(prefix+'.lock',os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW,0o600)
fcntl.flock(lock,fcntl.LOCK_EX)
if os.path.isfile(prefix+'/.installed') and os.access(executable,os.X_OK): sys.exit()
def run(*args,**env): subprocess.run(args,check=True,stdin=subprocess.DEVNULL,env={**os.environ,**env})
def head(path,size):
 with open(path,'rb') as file: return file.read(size)
try:
 shutil.rmtree(prefix,ignore_errors=True)
 os.mkdir(prefix,0o700)
 os.mkdir(prefix+'/bin',0o700)
 if 'npm' in source: run('npm','install','--global','--prefix',prefix,'--no-audit','--no-fund','--no-update-notifier',source['npm'])
 elif 'pypi' in source: run('pipx','install',source['pypi'],PIPX_HOME=prefix+'/pipx',PIPX_BIN_DIR=prefix+'/bin',PIPX_MAN_DIR=prefix+'/man')
 else:
  download=prefix+'/download'
  files=prefix+'/files'
  run('curl','--fail','--silent','--show-error','--location','--proto','=https','--proto-redir','=https','--output',download,source['url'])
  digest=hashlib.sha256()
  with open(download,'rb') as file:
   for chunk in iter(lambda: file.read(1048576),b''): digest.update(chunk)
  if source.get('sha256',digest.hexdigest())!=digest.hexdigest(): raise ValueError('The download does not match its sha256.')
  for magic,module in [(b'\x1f\x8b',gzip),(b'BZh',bz2),(b'\xfd7zXZ',lzma)]:
   if head(download,6).startswith(magic):
    with module.open(download) as packed, open(download+'.raw','wb') as raw: shutil.copyfileobj(packed,raw)
    os.replace(download+'.raw',download)
  start=head(download,262)
  if start.startswith((b'\x7fELF',b'#!')):
   os.replace(download,executable)
   os.chmod(executable,0o700)
  else:
   if start.startswith(b'PK\x03\x04'): run('unzip','-q',download,'-d',files)
   elif start[257:]==b'ustar':
    os.mkdir(files,0o700)
    run('tar','-xf',download,'-C',files)
   else: raise ValueError('The download is not a program or a tar or zip archive.')
   found=[path for path in (os.path.join(folder,name) for folder,_,names in os.walk(files) for name in names) if os.path.isfile(path) and os.path.realpath(path).startswith(files+'/')]
   named=sorted((path.count('/'),path) for path in found if os.path.basename(path)==command)
   runnable=[path for path in found if os.access(path,os.X_OK)]
   if not named and len(runnable)!=1: raise ValueError(f'The download has no {command} program.')
   chosen=named[0][1] if named else runnable[0]
   os.chmod(os.path.realpath(chosen),0o700)
   os.symlink(os.path.relpath(chosen,prefix+'/bin'),executable)
   os.remove(download)
 if not os.access(executable,os.X_OK): raise ValueError(f'The source has no {command} command.')
 open(prefix+'/.installed','x').close()
except Exception as error:
 shutil.rmtree(prefix,ignore_errors=True)
 sys.exit(str(error) if isinstance(error,ValueError) else f'Could not install {command} from its source.')
"##;

/// Post-mortem stop-checker (upstream `commandStopProgram`).
pub const COMMAND_STOP_PROGRAM: &str = r##"import os,sys,signal,time
proc=sys.argv[1]
user=os.getuid()
if not os.path.isdir(proc): sys.exit('The workspace has no %s to check its processes.'%proc)
def scan():
 table={}
 for name in os.listdir(proc):
  if not name.isdigit(): continue
  try:
   owner=os.stat(proc+'/'+name).st_uid
   with open(proc+'/'+name+'/stat') as f: values=f.read().rsplit(')',1)[1].split()
   table[int(name)]=(owner,values[0],int(values[1]),int(values[19]))
  except (FileNotFoundError,ProcessLookupError): pass
  except Exception as error: sys.exit('Nod could not read process %s: %s.'%(name,error))
 ancestors=set()
 pid=os.getpid()
 while pid in table and pid not in ancestors:
  ancestors.add(pid)
  pid=table[pid][2]
 try:
  with open(proc+'/1/cmdline','rb') as f: init=os.path.basename(f.read().split(b'\0')[0]) in [b'docker-init',b'tini']
 except Exception as error: sys.exit('Nod could not read the workspace init process: %s.'%error)
 children=sorted((started,pid) for pid,(_,_,parent,started) in table.items() if parent==1)
 main=children[0][1] if init and children else None
 return {pid:state for pid,(owner,state,_,_) in table.items() if owner==user and state not in ['Z','X'] and pid not in ancestors and pid not in [1,main]}
deadline=time.monotonic()+10
while True:
 found=scan()
 if not found: sys.exit(0)
 if time.monotonic()>deadline:
  counts={}
  for state in found.values(): counts[state]=counts.get(state,0)+1
  states=','.join('%s=%d'%(state,counts[state]) for state in sorted(counts))
  sys.exit('%d workspace processes are still running after SIGKILL (states: %s).'%(len(found),states))
 for pid in found:
  try: os.kill(pid,signal.SIGKILL)
  except ProcessLookupError: pass
  except OSError as error: sys.exit('Nod could not stop process %d: %s.'%(pid,error))
 time.sleep(0.1)
"##;

/// Artifact reader (upstream `artifactReadProgram`, chunk baked
/// in as 8388608): `O_NOFOLLOW` dir-walk, regular-file and size
/// guards, identity `dev:ino:size:mtime_ns:ctime_ns`, output is
/// `<identity>\n<data>` on stdout; failures write a token to
/// stderr and exit 1.
pub const ARTIFACT_READ_PROGRAM: &str = r##"import os,sys,json,stat
r=json.load(sys.stdin)
fds=[]
def fail(reason):
 sys.stderr.write(reason)
 sys.exit(1)
try:
 limit=int(r['maxBytes'])
 offset=int(r['offset'])
 if limit<1 or offset<0: raise ValueError()
 parts=r['path'].split('/')
 if not parts or any(p in ['', '.', '..'] for p in parts): raise ValueError()
 fd=os.open(r['base'],os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
 fds.append(fd)
 for part in parts[:-1]:
  fd=os.open(part,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=fd)
  fds.append(fd)
 fd=os.open(parts[-1],os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=fd)
 fds.append(fd)
 info=os.fstat(fd)
 if not stat.S_ISREG(info.st_mode): fail('not_file')
 if info.st_size>limit: fail('too_large')
 if offset>info.st_size: raise ValueError()
 identity='%d:%d:%d:%d:%d'%(info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)
 if r.get('identity') not in (None,identity): raise ValueError()
 want=min(8388608,info.st_size-offset)
 data=bytearray()
 while len(data)<want:
  chunk=os.pread(fd,want-len(data),offset+len(data))
  if not chunk: raise ValueError()
  data.extend(chunk)
 sys.stdout.buffer.write(identity.encode()+b'\n'+data)
except FileNotFoundError:
 fail('missing')
except Exception:
 sys.exit(1)
finally:
 for fd in reversed(fds): os.close(fd)
"##;

/// Artifact writer (upstream `artifactWriteProgram`): chunked
/// appends under a `.nod-upload-*` temp (mode 0644, b75a6e00:
/// staged files stay readable by the bot uid that must read
/// them; parent dirs are mode 0755 under a 022 umask), size-checked
/// per call, finished with fsync + `os.replace` + dir fsync.
/// `{..., remove:true}` deletes the temp (cleanup path). Errno
/// values map to the failure tokens in `artifacts`.
pub const ARTIFACT_WRITE_PROGRAM: &str = r##"import os,sys,json,stat,base64,errno
r=json.load(sys.stdin)
fds=[]
def fail(reason):
 sys.stderr.write(reason)
 sys.exit(1)
try:
 os.umask(0o022)
 parts=r['path'].split('/')
 if not parts or any(p in ['', '.', '..'] for p in parts): raise ValueError()
 temporary=r['temporary']
 if not temporary.startswith('.nod-upload-') or '/' in temporary: raise ValueError()
 try: fd=os.open(r['base'],os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
 except FileNotFoundError: fail('missing_base')
 fds.append(fd)
 for part in parts[:-1]:
  try: os.mkdir(part,mode=0o755,dir_fd=fd)
  except FileExistsError: pass
  fd=os.open(part,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=fd)
  fds.append(fd)
 if r.get('remove'):
  try: os.unlink(temporary,dir_fd=fd)
  except FileNotFoundError: pass
 else:
  offset=int(r['offset'])
  data=base64.b64decode(r['data'],validate=True)
  if offset<0 or len(data)>524288: raise ValueError()
  flags=os.O_WRONLY|os.O_NOFOLLOW|os.O_NONBLOCK
  flags=flags|(os.O_CREAT|os.O_EXCL if offset==0 else os.O_APPEND)
  file=os.open(temporary,flags,mode=0o644,dir_fd=fd)
  fds.append(file)
  info=os.fstat(file)
  if not stat.S_ISREG(info.st_mode) or info.st_size!=offset: raise ValueError()
  while data:
   written=os.write(file,data)
   if written<1: raise ValueError()
   data=data[written:]
  if r['done']:
   os.fsync(file)
   os.replace(temporary,parts[-1],src_dir_fd=fd,dst_dir_fd=fd)
   os.fsync(fd)
except OSError as e:
 codes={errno.ENOSPC:'no_space',errno.EDQUOT:'no_space',errno.EROFS:'read_only',errno.EACCES:'permission',errno.EPERM:'permission',errno.ENAMETOOLONG:'name_too_long',errno.EISDIR:'is_directory',errno.ENOTDIR:'not_directory',errno.ELOOP:'symlink'}
 code=codes.get(e.errno)
 if code: fail(code)
 sys.exit(1)
except Exception:
 sys.exit(1)
finally:
 for fd in reversed(fds): os.close(fd)
"##;

/// Per-command supervisor template (upstream
/// `workspaceCommandProgram`). `__CLI_INSTALL_PROGRAM_JSON__` is
/// replaced once with the JSON-encoded install program (a valid
/// Python string literal), mirroring upstream's
/// `JSON.stringify(cliInstallProgram)` interpolation.
const WORKSPACE_COMMAND_TEMPLATE: &str = r##"import os,sys,json,base64,selectors,subprocess,signal,time,threading,re,tempfile,shutil,glob
import ctypes
try: ctypes.CDLL(None,use_errno=True).prctl(36,1,0,0,0)
except Exception: pass
def read_request():
 buf=bytearray()
 while True:
  chunk=sys.stdin.buffer.raw.read(65536)
  if not chunk: return bytes(buf),b''
  nl=chunk.find(b'\n')
  if nl>=0:
   buf.extend(chunk[:nl+1])
   return bytes(buf),chunk[nl+1:]
  buf.extend(chunk)
  if len(buf)>1048576: raise ValueError('request_too_large')
home=None
def sealed(path):
 path=os.path.realpath(path)
 part=path
 while True:
  info=os.lstat(part)
  if info.st_uid not in (0,os.getuid()) or info.st_mode&0o022 and not info.st_mode&0o1000: raise ValueError()
  if part=='/': return path
  part=os.path.dirname(part)
try:
 line,control=read_request()
 if not line: raise ValueError('empty_request')
 r=json.loads(line)
 if not isinstance(r['args'],list) or not all(isinstance(v,str) for v in r['args']): raise ValueError()
 env=r.get('environment',{})
 if not isinstance(env,dict) or not all(isinstance(k,str) and len(k)<=64 and re.fullmatch(r'^(?=.*(?:TOKEN|KEY|SECRET|PASSWORD|_ID|_SID|USERNAME|USER|EMAIL|URL)$)[A-Z][A-Z0-9_]*$',k) and isinstance(v,str) and v for k,v in env.items()): raise ValueError()
 limit=int(r['maxBytes'])
 timeout=float(r['timeoutMs'])/1000
 if limit<1 or not 0<timeout: raise ValueError()
 cli=r.get('cli')
 if cli is None:
  if not r['args'] or env: raise ValueError()
  steps=[(r['args'],os.environ.copy(),timeout)]
 else:
  install=float(r['installTimeoutMs'])/1000
  if not re.fullmatch(r'[0-9a-f-]{36}',cli['id']) or not re.fullmatch(r'[A-Za-z][A-Za-z0-9_-]{0,63}',cli['command']) or not env or not 0<install: raise ValueError()
  prefix=sealed('.')+'/nod-cli-'+cli['id']
  os.close(os.open(prefix+'.lock',os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW,0o600))
  home=tempfile.mkdtemp(prefix='nod-cli-')
  system='/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin'
  base={'HOME':home,'XDG_CONFIG_HOME':home+'/.config','LANG':'C.UTF-8'}
  steps=[([sys.executable,'-I','-c',__CLI_INSTALL_PROGRAM_JSON__,prefix,json.dumps(cli)],{**base,'PATH':system},install),([prefix+'/bin/'+cli['command'],*r['args']],{**base,'PATH':prefix+'/bin:'+system,**env},timeout)]
except Exception as error:
 if home: shutil.rmtree(home,ignore_errors=True)
 text=str(error)
 detail=text if re.fullmatch(r'[A-Za-z][A-Za-z0-9_]{0,63}',text) else type(error).__name__
 print(json.dumps({'type':'error','reason':'invalid_request','detail':detail}),flush=True)
 sys.exit(1)
sel=selectors.DefaultSelector()
sel.register(sys.stdin.buffer.raw,selectors.EVENT_READ,'control')
reason=None
stopping=None
last_kill=0.0
sent=0
connected=True
p=None
code=-15
last=True
log=b''
def send(value):
 global connected
 try:
  sys.stdout.write(json.dumps(value)+'\n')
  sys.stdout.flush()
 except (BrokenPipeError,OSError):
  connected=False
  cancel('connection')
def output(kind,data):
 if connected: send({'type':kind,'data':base64.b64encode(data).decode('ascii')})
def finish(frame):
 if home: shutil.rmtree(home,ignore_errors=True)
 if connected: send(frame)
 sys.exit(frame['type']!='exit')
def members():
 found=[]
 if not os.path.isdir('/proc'): return found
 for name in os.listdir('/proc'):
  if not name.isdigit(): continue
  try:
   with open('/proc/'+name+'/stat') as f: values=f.read().rsplit(')',1)[1].split()
   if p.pid in [int(values[2]),int(values[3])] and values[0] not in ['Z','X']: found.append(int(name))
  except (OSError,ValueError,IndexError): pass
 return found
def descendants():
 table={}
 if not os.path.isdir('/proc'): return []
 for name in os.listdir('/proc'):
  if not name.isdigit(): continue
  try:
   with open('/proc/'+name+'/stat') as f: values=f.read().rsplit(')',1)[1].split()
  except (OSError,ValueError,IndexError): continue
  if values[0] in ['Z','X']: continue
  table[int(name)]=int(values[1])
 tree={os.getpid(),p.pid}
 grow=True
 while grow:
  grow=False
  for pid,ppid in table.items():
   if pid in tree: continue
   if ppid in tree: tree.add(pid); grow=True
 return sorted(tree-{os.getpid(),p.pid})
def kill(value):
 try: os.killpg(p.pid,value)
 except ProcessLookupError: pass
 if os.path.isdir('/proc'):
  for pid in set(members())|set(descendants()):
   try: os.kill(pid,value)
   except OSError: pass
def cancel(value):
 global reason,stopping
 if reason is not None: return
 reason=value
 stopping=time.monotonic()
 if p: kill(signal.SIGTERM)
def input_data():
 try: p.stdin.write(r.get('input','').encode('utf-8'));p.stdin.close()
 except (BrokenPipeError,OSError): pass
def group_running():
 if os.path.isdir('/proc'): return bool(members())
 try: os.killpg(p.pid,0);return True
 except ProcessLookupError: return False
 except PermissionError: return True
if len(control)>1024 or b'\n' in control: cancel('cancelled')
for index,(args,child_env,seconds) in enumerate(steps):
 if reason: break
 last=index==len(steps)-1
 try:
  if cli is not None:
   if any(os.lstat(path).st_uid==os.getuid() for path in glob.glob(os.path.dirname(prefix)+'/nod-cli-*') if not path.startswith(prefix)): raise ValueError()
   if last: sealed(args[0])
 except (OSError,ValueError):
  output('stderr',b'The connected CLI install is not sealed. Propose it again.\n')
  finish({'type':'exit','code':126,'reason':None})
 try: p=subprocess.Popen(args,stdin=subprocess.PIPE if last else subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.PIPE,start_new_session=True,env=child_env,cwd=home)
 except (OSError,ValueError) as error:
  output('stderr',(str(error)+'\n').encode())
  finish({'type':'exit','code':127,'reason':None})
 sel.register(p.stdout,selectors.EVENT_READ,'stdout')
 sel.register(p.stderr,selectors.EVENT_READ,'stderr')
 if last: threading.Thread(target=input_data,daemon=True).start()
 log=b''
 deadline=time.monotonic()+seconds
 while True:
  now=time.monotonic()
  if now>=deadline: cancel('timeout' if last else 'install')
  if reason and now-stopping>=2 and now-last_kill>=0.25:
   kill(signal.SIGKILL)
   last_kill=now
  if reason and now-stopping>=6: finish({'type':'error','reason':'stop_timeout'})
  for key,_ in sel.select(0.05):
   try: chunk=os.read(key.fileobj.fileno(),16384)
   except OSError: chunk=b''
   if not chunk:
    sel.unregister(key.fileobj)
    if key.data=='control': cancel('connection')
    continue
   if key.data=='control':
    control+=chunk
    if len(control)>1024 or b'\n' in control: cancel('cancelled')
   elif not last: log=(log+chunk)[-16384:]
   else:
    sent+=len(chunk)
    if sent>limit: cancel('limit')
    else: output(key.data,chunk)
  code=p.poll()
  if code is not None:
   try:
    while os.waitpid(-1,os.WNOHANG)[0]: pass
   except (ChildProcessError,OSError): pass
  streams=any(key.data in ['stdout','stderr'] for key in sel.get_map().values())
  if code is not None and not streams:
   if reason:
    if not members() and not descendants(): break
   elif not group_running():
    for pid in descendants():
     try: os.kill(pid,signal.SIGKILL)
     except OSError: pass
    break
 p.wait()
 if reason or code: break
if code and not last and not reason: output('stderr',log[-limit:])
finish({'type':'exit','code':code if p else -15,'reason':reason})
"##;

/// The supervisor program with the install program interpolated,
/// computed once (upstream builds it from template literals).
pub fn workspace_command_program() -> &'static str {
    static PROGRAM: OnceLock<String> = OnceLock::new();
    PROGRAM.get_or_init(|| {
        let encoded = serde_json::to_string(CLI_INSTALL_PROGRAM)
            .expect("install program serialization cannot fail");
        WORKSPACE_COMMAND_TEMPLATE.replace("__CLI_INSTALL_PROGRAM_JSON__", &encoded)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supervisor_program_bakes_install_and_env_gate() {
        let program = workspace_command_program();
        assert!(program.contains("prctl(36,1,0,0,0)"));
        assert!(program.contains("stop_timeout"));
        assert!(program.contains("len(k)<=64"));
        assert!(!program.contains("__CLI_INSTALL_PROGRAM_JSON__"));
        // The interpolated install program survives as data.
        assert!(program.contains("nod-cli-"));
    }

    #[test]
    fn artifact_programs_keep_nofollow_walk_and_fsync() {
        assert!(ARTIFACT_READ_PROGRAM.contains("O_NOFOLLOW"));
        assert!(ARTIFACT_READ_PROGRAM.contains("min(8388608"));
        assert!(ARTIFACT_WRITE_PROGRAM.contains("os.replace"));
        assert!(ARTIFACT_WRITE_PROGRAM.contains("os.fsync"));
        // b75a6e00: staged files are bot-readable (0644 files in
        // 0755 dirs under a 022 umask) instead of owner-only 0600.
        assert!(ARTIFACT_WRITE_PROGRAM.contains("os.umask(0o022)"));
        assert!(ARTIFACT_WRITE_PROGRAM.contains("mode=0o755"));
        assert!(ARTIFACT_WRITE_PROGRAM.contains("mode=0o644"));
        assert!(!ARTIFACT_WRITE_PROGRAM.contains("os.open(temporary,flags,mode=0o600"));
        // Bot-home privacy lives in the `.home` 700 ancestor
        // pinned by client prepare, never in staged-path modes:
        // attachments at thread-root-relative paths must stay
        // readable by the bot uid that must read them.
        assert!(!ARTIFACT_WRITE_PROGRAM.contains("mode=0o700"));
        assert!(COMMAND_STOP_PROGRAM.contains("deadline=time.monotonic()+10"));
    }
}
