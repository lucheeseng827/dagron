"""A TLS FTP server on loopback, for dagron-step-fetch's FTPS tests.

TLS is required on the control connection and on every data connection, as a
partner's FTPS server requires it. One user with a password, rooted in a
directory, may list and read. Prints the port it listens on, then serves.

    ftpsd.py ROOT CERT KEY USER PASSWORD

Needs pyftpdlib and pyOpenSSL (`pip install pyftpdlib pyopenssl`).
"""

import logging
import sys

from pyftpdlib.authorizers import DummyAuthorizer
from pyftpdlib.handlers import TLS_FTPHandler
from pyftpdlib.log import config_logging
from pyftpdlib.servers import FTPServer


def main() -> None:
    root, cert, key, user, password = sys.argv[1:6]
    # Each login logged, to stderr: the tests count them.
    config_logging(level=logging.INFO)
    authorizer = DummyAuthorizer()
    authorizer.add_user(user, password, root, perm="elr")

    class Handler(TLS_FTPHandler):
        pass

    Handler.authorizer = authorizer
    Handler.certfile = cert
    Handler.keyfile = key
    Handler.tls_control_required = True
    Handler.tls_data_required = True
    server = FTPServer(("127.0.0.1", 0), Handler)
    print(server.address[1], flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
