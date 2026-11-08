import os,signal,time,unittest
import test_recovery
@unittest.skipUnless(os.environ.get("TS_GPU_TEST_BINARY"),"requires fake NVML binary")
class GpuRecoveryTests(test_recovery.RecoveryTests):
 def setUp(self):
  self.saved=test_recovery.BINARY
  test_recovery.BINARY=os.environ["TS_GPU_TEST_BINARY"]
  super().setUp()
  state=self.d/"gpu-state";state.write_text("100 100 100")
  # Reinitialize the isolated daemon with the fake inventory.
  self.ts("-K");time.sleep(.1)
  self.env["TS_TEST_GPU_STATE"]=str(state)
  (self.d/"state").unlink()
  self.ts("-l")
 def tearDown(self):
  try:super().tearDown()
  finally:test_recovery.BINARY=self.saved
 def test_allowed_gpu_and_reservation_survive(self):
  self.ts("-S",2)
  a,p=self.submit("-G",1,"--gpu-ids","1","sh","-c",'echo "$CUDA_VISIBLE_DEVICES" > "$1"; while [ ! -f "$2" ]; do sleep .05; done',"job",self.d/"first-gpu",self.d/"gate")
  self.wait(lambda:(self.d/"first-gpu").exists())
  b,q=self.submit("-G",1,"--gpu-ids","1","sh","-c",'echo "$CUDA_VISIBLE_DEVICES" > "$1"',"job",self.d/"second-gpu")
  os.kill(self.pid(),signal.SIGKILL);time.sleep(1.3)
  self.assertEqual(self.ts("-s",b).strip(),"allocating")
  self.assertFalse((self.d/"second-gpu").exists())
  c,r=self.submit("-G",1,"--gpu-ids","0","true");self.assertEqual(r.wait(timeout=8),0,r.stderr.read())
  (self.d/"gate").touch();self.assertEqual(p.wait(timeout=8),0);self.assertEqual(q.wait(timeout=8),0)
  self.assertEqual((self.d/"first-gpu").read_text(),"1\n")
  self.assertEqual((self.d/"second-gpu").read_text(),"1\n")
