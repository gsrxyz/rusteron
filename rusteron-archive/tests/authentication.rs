#![forbid(unsafe_code)]

use rusteron_archive::*;
use std::cell::Cell;
use std::path::PathBuf;
use std::process::{Child, Command};
use std::rc::Rc;
use std::time::Duration;

struct ArchiveProcess {
    child: Child,
    directory: PathBuf,
}

impl ArchiveProcess {
    fn start() -> Self {
        let directory =
            std::env::temp_dir().join(format!("rusteron-auth-{}-{}", std::process::id(), Aeron::nano_clock()));
        std::fs::create_dir_all(&directory).unwrap();
        let jar = std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/aeron/aeron-all/build/libs"))
            .expect("build Aeron's Java jars before running archive integration tests")
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|extension| extension == "jar"))
            .expect("aeron-all jar");
        // SampleAuthenticatorSupplier is part of Aeron's existing aeron-all jar.
        let child = Command::new("java")
            .args(["--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED", "-cp"])
            .arg(jar)
            .arg(format!("-Daeron.dir={}", directory.join("driver").display()))
            .arg(format!("-Daeron.archive.dir={}", directory.join("archive").display()))
            .args([
                "-Daeron.archive.id=92",
                "-Daeron.ipc.term.buffer.length=65536",
                "-Daeron.archive.control.channel=aeron:udp?endpoint=localhost:0",
                "-Daeron.archive.replication.channel=aeron:udp?endpoint=localhost:0",
                "-Daeron.archive.recording.events.enabled=false",
                "-Daeron.archive.authenticator.supplier=io.aeron.samples.archive.SampleAuthenticatorSupplier",
                "io.aeron.archive.ArchivingMediaDriver",
            ])
            .spawn()
            .unwrap();
        Self { child, directory }
    }
}

impl Drop for ArchiveProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn timeout() -> Duration {
    Duration::from_secs(if std::env::var_os("RUSTERON_VALGRIND").is_some() {
        90
    } else {
        30
    })
}

fn archive_context(client: &Aeron) -> AeronArchiveContext {
    let context = AeronArchiveContext::new().unwrap();
    context.set_aeron(client).unwrap();
    context.set_control_request_channel(c"aeron:ipc").unwrap();
    context.set_control_response_channel(c"aeron:ipc").unwrap();
    context
}

fn assert_authenticated(archive: AeronArchive) {
    assert_eq!(archive.get_archive_id(), 92);
    // Check a control request after authentication.
    assert!(archive.collect_recordings(|_| true).unwrap().is_empty());
    archive.close().unwrap();
}

fn assert_rejected(context: &AeronArchiveContext, client: &Aeron) {
    let result = AeronArchiveAsyncConnect::new_with_aeron(context, client)
        .unwrap()
        .poll_blocking(timeout());
    let error = result
        .expect_err("the archive must reject unauthenticated sessions")
        .capture_errmsg();
    // Check the server's rejection, so a timeout or transport failure cannot pass.
    assert!(error.to_string().contains("authentication rejected"), "{error}");
}

struct ChallengeCredentials {
    calls: Rc<Cell<usize>>,
    valid_response: bool,
}

impl AeronArchiveCredentials for ChallengeCredentials {
    fn encoded_credentials(&mut self) -> Vec<u8> {
        b"admin:adminC".to_vec()
    }

    fn on_challenge(&mut self, challenge: &[u8]) -> Vec<u8> {
        assert_eq!(challenge, b"challenge!");
        self.calls.set(self.calls.get() + 1);
        if self.valid_response {
            b"admin:CSadmin".to_vec()
        } else {
            b"invalid".to_vec()
        }
    }
}

#[test]
fn archive_authentication_accepts_rejects_and_challenges_credentials() {
    let server = ArchiveProcess::start();
    let client = Aeron::connect_dir(server.directory.join("driver").to_str().unwrap()).unwrap();

    assert_rejected(&archive_context(&client), &client);
    for credentials in [b"invalid".as_slice(), &[], &[1, 0, 0xff]] {
        let mut context = archive_context(&client);
        context.set_credentials(credentials).unwrap();
        assert_rejected(&context, &client);
    }

    let mut context = archive_context(&client);
    let mut credentials = b"admin:admin".to_vec();
    context.set_credentials(&credentials).unwrap();
    credentials.fill(0);
    drop(credentials);
    let connect = AeronArchiveAsyncConnect::new_with_aeron(&context, &client).unwrap();
    drop(context);
    assert_authenticated(connect.poll_blocking(timeout()).unwrap());

    for valid_response in [true, false] {
        let calls = Rc::new(Cell::new(0));
        let lifetime = Rc::downgrade(&calls);
        let mut context = archive_context(&client);
        context
            .set_credentials_supplier_handler(ChallengeCredentials {
                calls: calls.clone(),
                valid_response,
            })
            .unwrap();
        let connect = AeronArchiveAsyncConnect::new_with_aeron(&context, &client).unwrap();
        // The pending connection must retain its supplier after this replacement.
        context.set_credentials(b"invalid replacement").unwrap();
        drop(context);
        if valid_response {
            assert_authenticated(connect.poll_blocking(timeout()).unwrap());
        } else {
            let error = connect.poll_blocking(timeout()).unwrap_err().capture_errmsg();
            assert!(error.to_string().contains("authentication rejected"), "{error}");
        }
        drop(connect);
        assert_eq!(calls.get(), 1, "the challenge must reach the Rust supplier");
        drop(calls);
        assert!(
            lifetime.upgrade().is_none(),
            "the credentials supplier must be released"
        );
    }
    client.close().unwrap();
}
