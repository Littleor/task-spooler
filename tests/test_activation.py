import fcntl,json,os,subprocess,tempfile,time,unittest,shutil
from pathlib import Path
BINARY=str(Path(os.environ.get("TS_BINARY","build-test/ts")).resolve())
class ActivationTests(unittest.TestCase):
 def test_fenced_idle_activation(self):
  with tempfile.TemporaryDirectory(prefix="ts-activate-",dir="/tmp") as name:
   d=Path(name);installed=d/"ts";shutil.copy2(BINARY,installed)
   config=d/"queue.env";config.write_text("export TS_SLOTS=1\n")
   env=dict(os.environ,TS_SOCKET=str(d/"socket"));env.pop("TS_STATE_PATH",None);env.pop("TS_FEISHU_WEBHOOK",None)
   def ts(*args):return subprocess.check_output([str(installed),*args],env=env,text=True)
   ts("-f","true")
   lock=(d/"lock").open("a");fcntl.flock(lock,fcntl.LOCK_SH)
   p=subprocess.Popen(["python3","tools/activate_when_idle.py","--candidate",BINARY,"--installed",str(installed),"--lock",str(d/"lock"),"--state-dir",str(d/"state"),"--config",str(config),"--socket",str(d/"socket"),"--poll-seconds",".05"],env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
   time.sleep(.3);self.assertIsNone(p.poll());self.assertFalse((d/"state/queue.state").exists())
   fcntl.flock(lock,fcntl.LOCK_UN);lock.close()
   out,err=p.communicate(timeout=10);self.assertEqual(p.returncode,0,err.decode())
   receipt=json.loads((d/"state/activation.json").read_text());self.assertEqual(receipt["stage"],"active")
   env["TS_STATE_PATH"]=str(d/"state/queue.state")
   self.assertEqual(ts("-S").strip(),"2")
   self.assertEqual(ts("-f","true").strip(),"1")
   ts("-K");time.sleep(.1)
