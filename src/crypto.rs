use std::sync::Arc;

use rand::Rng;
use rcgen::generate_simple_self_signed;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::crypto::CryptoProvider;
use rustls::{DigitallySignedStruct, Error as RustlsError, SignatureScheme};
use sha2::{Digest, Sha256};
use spake2::{Ed25519Group, Identity, Password, Spake2};
use subtle::ConstantTimeEq;

use crate::error::{LanBeamError, Result};

const SPAKE_ID_A: &[u8] = b"lanbeam-sender-v1";
const SPAKE_ID_B: &[u8] = b"lanbeam-receiver-v1";

/// Ephemeral self-signed TLS 1.3 identity for a LANBeam node.
#[derive(Clone)]
pub struct NodeIdentity {
    pub cert_der: CertificateDer<'static>,
    pub key_der: Vec<u8>,
    pub fingerprint: [u8; 32],
}

impl NodeIdentity {
    /// Generates a fresh ephemeral self-signed X.509 certificate and computes its SHA-256 fingerprint.
    pub fn generate() -> Result<Self> {
        let certified = generate_simple_self_signed(vec!["lanbeam.local".to_string()])
            .map_err(|e| LanBeamError::Protocol(format!("cert generation failed: {e}")))?;
        let cert_der = certified.cert.der().clone();
        let key_der = certified.key_pair.serialize_der();

        let mut hasher = Sha256::new();
        hasher.update(cert_der.as_ref());
        let fp_bytes = hasher.finalize();
        let mut fingerprint = [0u8; 32];
        fingerprint.copy_from_slice(&fp_bytes);

        Ok(Self {
            cert_der,
            key_der,
            fingerprint,
        })
    }

    pub fn fingerprint_hex(&self) -> String {
        hex::encode(self.fingerprint)
    }

    pub fn private_key(&self) -> PrivateKeyDer<'static> {
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.key_der.clone()))
    }
}

/// Verifies a peer's TLS certificate against an optional pinned SHA-256 fingerprint.
/// When `expected_fingerprint` is `None` (direct-IP connect without prior beacon),
/// TLS still encrypts the channel and `SPAKE2` provides mutual authentication.
#[derive(Debug)]
pub struct FingerprintVerifier {
    expected_fingerprint: Option<[u8; 32]>,
    provider: Arc<CryptoProvider>,
}

impl FingerprintVerifier {
    pub fn new(expected_fingerprint: Option<[u8; 32]>) -> Self {
        Self {
            expected_fingerprint,
            provider: Arc::new(rustls::crypto::ring::default_provider()),
        }
    }
}

impl ServerCertVerifier for FingerprintVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, RustlsError> {
        if let Some(expected) = self.expected_fingerprint {
            let mut hasher = Sha256::new();
            hasher.update(end_entity.as_ref());
            let actual = hasher.finalize();
            if actual.as_slice().ct_eq(&expected).unwrap_u8() != 1 {
                return Err(RustlsError::General(
                    "Certificate fingerprint mismatch".to_string(),
                ));
            }
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Generates a random 6-digit human-friendly pairing PIN formatted as `XXX-XXX`.
pub fn generate_pin() -> String {
    let mut rng = rand::thread_rng();
    let a: u16 = rng.gen_range(100..1000);
    let b: u16 = rng.gen_range(100..1000);
    format!("{a:03}-{b:03}")
}

/// Normalizes a user-entered PIN (strips spaces/dashes) for SPAKE2 key derivation.
fn normalize_pin(pin: &str) -> Vec<u8> {
    pin.chars()
        .filter(|c| !c.is_whitespace() && *c != '-')
        .collect::<String>()
        .into_bytes()
}

/// Sender-side SPAKE2 session.
pub struct PakeSender {
    state: Spake2<Ed25519Group>,
    pub outbound_msg: Vec<u8>,
}

impl PakeSender {
    pub fn start(pin: &str) -> Self {
        let pw = Password::new(normalize_pin(pin));
        let (state, outbound_msg) = Spake2::<Ed25519Group>::start_a(
            &pw,
            &Identity::new(SPAKE_ID_A),
            &Identity::new(SPAKE_ID_B),
        );
        Self {
            state,
            outbound_msg,
        }
    }

    /// Completes SPAKE2 and returns a 32-byte BLAKE3 key-confirmation tag.
    pub fn finish(self, peer_msg: &[u8]) -> Result<[u8; 32]> {
        let key = self
            .state
            .finish(peer_msg)
            .map_err(|_| LanBeamError::AuthFailed)?;
        Ok(*blake3::keyed_hash(b"lanbeam-pake-confirm-v1-padding!", &key).as_bytes())
    }
}

/// Receiver-side SPAKE2 session.
pub struct PakeReceiver {
    state: Spake2<Ed25519Group>,
    pub outbound_msg: Vec<u8>,
}

impl PakeReceiver {
    pub fn start(pin: &str) -> Self {
        let pw = Password::new(normalize_pin(pin));
        let (state, outbound_msg) = Spake2::<Ed25519Group>::start_b(
            &pw,
            &Identity::new(SPAKE_ID_A),
            &Identity::new(SPAKE_ID_B),
        );
        Self {
            state,
            outbound_msg,
        }
    }

    /// Completes SPAKE2 and verifies the peer's confirmation tag in constant time.
    pub fn finish_and_verify(self, peer_msg: &[u8], peer_tag: &[u8; 32]) -> Result<[u8; 32]> {
        let key = self
            .state
            .finish(peer_msg)
            .map_err(|_| LanBeamError::AuthFailed)?;
        let expected_tag = *blake3::keyed_hash(b"lanbeam-pake-confirm-v1-padding!", &key).as_bytes();
        if expected_tag.ct_eq(peer_tag).unwrap_u8() != 1 {
            return Err(LanBeamError::AuthFailed);
        }
        Ok(expected_tag)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spake2_matching_pin_succeeds() {
        let sender = PakeSender::start("482-915");
        let msg_a = sender.outbound_msg.clone();
        let receiver = PakeReceiver::start("482 915");
        let tag_a = sender.finish(&receiver.outbound_msg).unwrap();
        let tag_b = receiver
            .finish_and_verify(&msg_a, &tag_a)
            .unwrap();
        assert_eq!(tag_a, tag_b);
    }

    #[test]
    fn spake2_wrong_pin_fails() {
        let sender = PakeSender::start("482-915");
        let msg_a = sender.outbound_msg.clone();
        let receiver = PakeReceiver::start("999-111");
        let tag_a = sender.finish(&receiver.outbound_msg).unwrap();
        let res = receiver.finish_and_verify(&msg_a, &tag_a);
        assert!(matches!(res, Err(LanBeamError::AuthFailed)));
    }

    #[test]
    fn fingerprint_verifier_accepts_and_rejects() {
        let id = NodeIdentity::generate().unwrap();
        let verifier_ok = FingerprintVerifier::new(Some(id.fingerprint));
        let server_name = ServerName::try_from("lanbeam.local").unwrap();
        assert!(verifier_ok
            .verify_server_cert(&id.cert_der, &[], &server_name, &[], UnixTime::now())
            .is_ok());

        let mut bad_fp = id.fingerprint;
        bad_fp[0] ^= 0xFF;
        let verifier_bad = FingerprintVerifier::new(Some(bad_fp));
        assert!(verifier_bad
            .verify_server_cert(&id.cert_der, &[], &server_name, &[], UnixTime::now())
            .is_err());
    }
}
