Optional: after a successful local run, capture artifacts here for reviewers, e.g.

  kubectl -n mlops logs <worker-pod> > outputs/job-a-001.log
  mc cp team-a/team-a/outputs/job-a-001/embeddings.npy outputs/

and a quick shape check:

  python -c "import numpy as np; a=np.load('outputs/embeddings.npy'); print(a.shape, a.dtype)"
