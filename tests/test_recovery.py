"""Destructive tests use private CPU queues only, never the shared daemon."""
import json, os, signal, subprocess, tempfile, time, unittest
from pathlib import Path
BINARY=str(Path(os.environ.get("TS_BINARY","build-test/ts")).resolve())
class RecoveryTests(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory(prefix="ts-recovery-",dir="/tmp")
  self.d=Path(self.tmp.name)
  self.env=dict(os.environ,TS_SOCKET=str(self.d/"socket"),TS_STATE_PATH=str(self.d/"state"),TS_SLOTS="1")
  self.env.pop("TS_FEISHU_WEBHOOK",None);self.env["MARKER"]="durable quoted value";self.clients=[]
  self.ts("-l")
 def ts(self,*args):
  p=subprocess.run([BINARY,*map(str,args)],env=self.env,text=True,capture_output=True,timeout=10)
  self.assertEqual(p.returncode,0,p.stderr);return p.stdout
 def jobs(self):return json.loads(self.ts("-M","json"))
 def wait(self,predicate):
  end=time.monotonic()+12
  while time.monotonic()<end:
   if predicate():return
   time.sleep(.05)
  self.fail("condition timed out")
 def pid(self):
  token=("TS_SOCKET="+self.env["TS_SOCKET"]).encode()
  inode=next(x.split()[6] for x in Path("/proc/net/unix").read_text().splitlines() if x.endswith(" "+self.env["TS_SOCKET"]) and x.split()[3]=="00010000")
  for d in Path("/proc").glob("[0-9]*"):
   try:
    if token in (d/"environ").read_bytes().split(b"\0") and any(os.readlink(f)=="socket:["+inode+"]" for f in (d/"fd").iterdir()):return int(d.name)
   except (OSError,ValueError):pass
  self.fail("daemon not found")
 def submit(self,*args):
  p=subprocess.Popen([BINARY,"-f",*map(str,args)],env=self.env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
  jid=int(p.stdout.readline());self.clients.append(p);return jid,p
 def tearDown(self):
  (self.d/"gate").touch()
  for p in self.clients:
   try:p.wait(timeout=5)
   except subprocess.TimeoutExpired:p.kill();p.wait()
  for p in self.clients:
   p.stdout.close();p.stderr.close()
  try:self.ts("-K")
  except Exception:pass
  time.sleep(.1)
  if (self.d/"socket.error").exists():
   Path("/tmp/ts-recovery-"+self.__class__.__name__+"-"+self._testMethodName+"-error").write_text((self.d/"socket.error").read_text())
  self.tmp.cleanup()
 def test_running_and_queued_survive_repeated_sigkill(self):
  cmd='echo start >> "$1"; while [ ! -f "$2" ]; do sleep .05; done; exit 7'
  a,pa=self.submit("sh","-c",cmd,"job",self.d/"starts",self.d/"gate")
  b,pb=self.submit("-D",a,"sh","-c",'echo "$MARKER:$PWD" > "$1"',"job",self.d/"second")
  self.wait(lambda:(self.d/"starts").exists())
  for _ in range(3):
   os.kill(self.pid(),signal.SIGKILL);time.sleep(1.3)
   self.assertEqual([x["ID"] for x in self.jobs()],[a,b])
   self.assertIsNone(pb.poll(),pb.stderr.read() if pb.poll() is not None else "")
   self.assertEqual(self.ts("-S").strip(),"1")
  (self.d/"gate").touch()
  self.assertEqual(pa.wait(timeout=12),7);self.assertEqual(pb.wait(timeout=12),0,pb.stderr.read())
  self.assertEqual((self.d/"starts").read_text(),"start\n")
  self.assertEqual((self.d/"second").read_text().strip(),"durable quoted value:"+os.getcwd())
  self.assertEqual(self.ts("-s",a).strip(),"finished")
  self.assertIn("exit code 7",self.ts("-i",a))
  os.kill(self.pid(),signal.SIGKILL);self.assertIn("exit code 7",self.ts("-i",a))

 def test_waiter_reconnects(self):
  a,p=self.submit("sh","-c",'while [ ! -f "$1" ]; do sleep .05; done; exit 3',"job",self.d/"gate")
  waiter=subprocess.Popen([BINARY,"-w",str(a)],env=self.env,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
  time.sleep(.15);os.kill(self.pid(),signal.SIGKILL);time.sleep(1.2)
  (self.d/"gate").touch()
  self.assertEqual(waiter.wait(timeout=12),3);waiter.stdout.close();waiter.stderr.close()
 def test_concurrent_cold_start(self):
  import concurrent.futures
  self.ts("-K");time.sleep(.1)
  with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
   results=list(pool.map(lambda _:self.ts("-l"),range(32)))
  self.assertEqual(len(results),32);self.assertEqual(self.jobs(),[])
 def test_truncated_message_does_not_kill_server(self):
  import socket,struct
  pid=self.pid()
  for message in [b"short",struct.pack("i",1)+struct.pack("10i",100,1,1,0,0,0,1,1,0,1)+b"\\0"*4+b"partial"]:
   sock=socket.socket(socket.AF_UNIX);sock.connect(self.env["TS_SOCKET"]);sock.sendall(message);sock.close()
   time.sleep(.1)
   self.assertEqual(self.pid(),pid);self.jobs()
 def test_settings_and_ids_persist(self):
  self.ts("-S",2);a,p=self.submit("true");self.assertEqual(p.wait(timeout=10),0)
  os.kill(self.pid(),signal.SIGKILL)
  self.assertEqual(self.ts("-S").strip(),"2")
  b,p=self.submit("true");self.assertGreater(b,a)
 def test_disconnected_queued_client_does_not_crash(self):
  # Non-durable mode reproduces the original busy_slots==0 fatal path.
  self.ts("-K");time.sleep(.1)
  self.env.pop("TS_STATE_PATH");self.ts("-l");pid=self.pid()
  a,p=self.submit("-N",2,"sleep",20);p.terminate();p.wait(timeout=5)
  self.wait(lambda:self.ts("-s",a).strip()=="finished")
  self.assertEqual(self.pid(),pid)
 def test_corrupt_snapshot_fails_closed(self):
  self.ts("-K");time.sleep(.1);(self.d/"state").write_bytes(b"broken")
  p=subprocess.run([BINARY,"-l"],env=self.env,capture_output=True,timeout=10)
  self.assertNotEqual(p.returncode,0)
if __name__=="__main__":unittest.main()
