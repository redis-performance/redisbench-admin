#  BSD 3-Clause License
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#
import json

import redisbench_admin.profilers.daemon as daemon


def test_perf_daemon_serves_requests(tmp_path, monkeypatch):
    # PerfDaemon registers its endpoints on the module-level Flask app at
    # construction time. It used to also register a before_first_request
    # hook, which Flask removed in 2.3, so construction itself raised
    # AttributeError and `perf-daemon start` never got to serve anything.
    # Perf() runs `$PERF --version` on construction; CI hosts have no perf.
    fake_perf = tmp_path / "perf"
    fake_perf.write_text("#!/bin/sh\necho 'perf version 6.8.0'\n")
    fake_perf.chmod(0o755)
    monkeypatch.setenv("PERF", str(fake_perf))
    monkeypatch.setattr(daemon, "PERF_DAEMON_LOGNAME", str(tmp_path / "pd.log"))
    daemon.PerfDaemon()
    client = daemon.app.test_client()

    reply = client.get("/ping")
    assert reply.status_code == 200
    assert json.loads(reply.data) == {"result": True}

    reply = client.get("/profiler/perf/status/1")
    assert reply.status_code == 200
    assert json.loads(reply.data) == {"running": False}
