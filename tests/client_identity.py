import subprocess


def issue_client_identity(directory):
    ca, ca_key = directory / "client-ca.pem", directory / "ca.key"
    client_cert, client_key = directory / "device.pem", directory / "device.key"
    csr = directory / "device.csr"
    for args in [
        ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=device-ca",
         "-addext", "basicConstraints=critical,CA:TRUE", "-keyout", ca_key, "-out", ca],
        ["req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=device", "-keyout", client_key, "-out", csr],
        ["x509", "-req", "-in", csr, "-CA", ca, "-CAkey", ca_key, "-set_serial", "2", "-days", "1", "-out", client_cert],
    ]:
        subprocess.run(["openssl", *args], check=True, capture_output=True)
    return ca, client_cert, client_key
