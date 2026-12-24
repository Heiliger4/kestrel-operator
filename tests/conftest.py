import os, sys, pathlib, tempfile
os.environ["OPERATOR_MODEL_OFFLINE"] = "1"
os.environ["OPERATOR_RUNTIME"] = tempfile.mkdtemp()
os.environ["OPERATOR_TRACES"] = tempfile.mkdtemp()
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
os.environ["OPERATOR_KILL_FILE"] = os.path.join(tempfile.mkdtemp(), "KILL")
