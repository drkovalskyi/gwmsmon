"""The services' systemd sandbox (audit 2026-12-05).

The account the services run as has sudo and a login, and its home
holds its SSH keys, login scripts and the Python packages installed
with pip --user. A service that could write there, or read the EOS
keytab, would turn any code-execution bug into root.
"""

import configparser
import glob
import os

UNITS = sorted(glob.glob(os.path.join(os.path.dirname(__file__), "..",
                                      "systemd", "*.service")))


def _service(path):
    cp = configparser.ConfigParser(strict=False, interpolation=None)
    cp.optionxform = str
    cp.read(path)
    return cp["Service"]


def test_every_service_is_sandboxed():
    assert len(UNITS) == 4
    for path in UNITS:
        s = _service(path)
        name = os.path.basename(path)
        assert s.get("User") == "gwmsmon", name
        assert s.get("ProtectSystem") == "strict", name
        hidden = s.get("InaccessiblePaths", "").split()
        assert "/var/lib/gwmsmon/.ssh" in hidden, name
        assert "/etc/gwmsmon-eos.keytab" in hidden, name
        assert s.get("NoNewPrivileges") == "yes", name
        assert s.get("CapabilityBoundingSet") == "", name
        # nothing under the home is writable
        for p in s.get("ReadWritePaths", "").split():
            assert not p.lstrip("-").startswith("/var/lib/gwmsmon"), (name, p)
