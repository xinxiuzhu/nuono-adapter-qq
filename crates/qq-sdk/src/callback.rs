use ed25519_dalek::{Signature, Signer, SigningKey, Verifier};
use serde::{Deserialize, Serialize};

use crate::types::OP_HTTP_CALLBACK_ACK;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallbackValidationData {
    pub plain_token: String,
    pub event_ts: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallbackValidationResponse {
    pub plain_token: String,
    pub signature: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallbackAck {
    pub op: i32,
    pub d: i32,
}

pub fn callback_ack(success: bool) -> CallbackAck {
    CallbackAck {
        op: OP_HTTP_CALLBACK_ACK,
        d: if success { 0 } else { 1 },
    }
}

pub fn callback_validation_response(
    secret: &str,
    data: &CallbackValidationData,
) -> CallbackValidationResponse {
    CallbackValidationResponse {
        plain_token: data.plain_token.clone(),
        signature: sign_callback_validation(secret, &data.event_ts, &data.plain_token),
    }
}

pub fn verify_callback_signature(
    secret: &str,
    timestamp: &str,
    raw_body: &[u8],
    signature_hex: &str,
) -> bool {
    let Ok(signature_bytes) = hex::decode(signature_hex) else {
        return false;
    };
    let Ok(signature) = Signature::from_slice(&signature_bytes) else {
        return false;
    };

    let signing_key = signing_key(secret);
    let message = callback_message(timestamp, raw_body);
    signing_key
        .verifying_key()
        .verify(&message, &signature)
        .is_ok()
}

pub fn sign_callback_validation(secret: &str, event_ts: &str, plain_token: &str) -> String {
    let signature = signing_key(secret).sign(&callback_message(event_ts, plain_token.as_bytes()));
    hex::encode(signature.to_bytes())
}

fn signing_key(secret: &str) -> SigningKey {
    let secret = secret.as_bytes();
    let mut seed = [0_u8; 32];
    if !secret.is_empty() {
        for (index, byte) in seed.iter_mut().enumerate() {
            *byte = secret[index % secret.len()];
        }
    }
    SigningKey::from_bytes(&seed)
}

fn callback_message(timestamp: &str, body: &[u8]) -> Vec<u8> {
    let mut message = Vec::with_capacity(timestamp.len() + body.len());
    message.extend_from_slice(timestamp.as_bytes());
    message.extend_from_slice(body);
    message
}

#[cfg(test)]
mod tests {
    use ed25519_dalek::{Signature, Verifier};

    use super::*;

    const SECRET: &str = "callback-secret";
    const TIMESTAMP: &str = "1720000000";
    const RAW_BODY: &[u8] = br#"{"op":0,"d":{"content":"hello"}}"#;
    const SIGNATURE: &str = "43c2beb3787f7282f76fd3d0a52c5411d70ef1583b3811cf8b59a521256f28cb9c5e50742f88fb40f67586df0ebcab4c2b6dcaa6cee1cb9af677674551e1d90d";

    #[test]
    fn callback_signature_matches_fixed_vector() {
        let signature = hex::encode(
            signing_key(SECRET)
                .sign(&callback_message(TIMESTAMP, RAW_BODY))
                .to_bytes(),
        );
        assert_eq!(signature, SIGNATURE);
        assert!(verify_callback_signature(
            SECRET, TIMESTAMP, RAW_BODY, SIGNATURE
        ));
    }

    #[test]
    fn validation_signature_matches_official_document_vector() {
        const OFFICIAL_SECRET: &str = "DG5g3B4j9X2KOErG";
        const OFFICIAL_TIMESTAMP: &str = "1725442341";
        const OFFICIAL_TOKEN: &str = "Arq0D5A61EgUu4OxUvOp";
        const OFFICIAL_SIGNATURE: &str = "87befc99c42c651b3aac0278e71ada338433ae26fcb24307bdc5ad38c1adc2d01bcfcadc0842edac85e85205028a1132afe09280305f13aa6909ffc2d652c706";
        assert_eq!(
            sign_callback_validation(OFFICIAL_SECRET, OFFICIAL_TIMESTAMP, OFFICIAL_TOKEN),
            OFFICIAL_SIGNATURE
        );
    }

    #[test]
    fn callback_signature_rejects_tampering_and_invalid_hex() {
        assert!(!verify_callback_signature(
            SECRET,
            TIMESTAMP,
            br#"{"op":0,"d":{"content":"tampered"}}"#,
            SIGNATURE,
        ));
        assert!(!verify_callback_signature(
            SECRET,
            "1720000001",
            RAW_BODY,
            SIGNATURE,
        ));
        assert!(!verify_callback_signature(
            SECRET, TIMESTAMP, RAW_BODY, "not-hex",
        ));
        assert!(!verify_callback_signature(
            SECRET, TIMESTAMP, RAW_BODY, "00",
        ));
    }

    #[test]
    fn secret_seed_repeats_or_truncates_to_32_bytes() {
        let short = signing_key("abc").to_bytes();
        assert_eq!(&short[..9], b"abcabcabc");
        assert_eq!(&short[30..], b"ab");

        let long_secret = "0123456789abcdef0123456789abcdef-extra";
        assert_eq!(
            signing_key(long_secret).to_bytes(),
            *b"0123456789abcdef0123456789abcdef"
        );
    }

    #[test]
    fn validation_signature_is_verifiable() {
        let data = CallbackValidationData {
            plain_token: "plain-token".into(),
            event_ts: "1720000000".into(),
        };
        let response = callback_validation_response(SECRET, &data);
        let signature = Signature::from_slice(&hex::decode(&response.signature).unwrap()).unwrap();
        signing_key(SECRET)
            .verifying_key()
            .verify(
                &callback_message(&data.event_ts, data.plain_token.as_bytes()),
                &signature,
            )
            .unwrap();
        assert_eq!(response.plain_token, data.plain_token);
    }

    #[test]
    fn callback_protocol_dtos_use_expected_ops() {
        assert_eq!(callback_ack(true).op, OP_HTTP_CALLBACK_ACK);
        assert_eq!(crate::types::OP_CALLBACK_VALIDATION, 13);
        assert_eq!(
            serde_json::to_value(callback_ack(true)).unwrap(),
            serde_json::json!({"op": 12, "d": 0})
        );
        assert_eq!(
            serde_json::to_value(callback_ack(false)).unwrap(),
            serde_json::json!({"op": 12, "d": 1})
        );
    }
}
