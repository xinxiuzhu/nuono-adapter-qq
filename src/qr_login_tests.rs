use super::*;

#[test]
fn qr_result_authenticates_and_decrypts_credentials() {
    let key = [23; 32];
    let nonce = [41; 12];
    let cipher = Aes256Gcm::new((&key).into());
    let encrypted = cipher
        .encrypt(&Nonce::from(nonce), b"synthetic-app-secret".as_slice())
        .unwrap();
    let raw = [nonce.as_slice(), encrypted.as_slice()].concat();
    let data =
        json!({"status":2, "bot_appid":"12345678", "bot_encrypt_secret":STANDARD.encode(&raw)});
    let QrLoginStatus::Complete(config) = login_result(&data, &key).unwrap() else {
        panic!("Expected verified credentials")
    };
    assert_eq!(
        config,
        json!({"app_id":"12345678", "app_secret":"synthetic-app-secret"})
    );
    assert!(login_result(&data, &[24; 32]).is_err());
    let mut tampered = raw;
    *tampered.last_mut().unwrap() ^= 1;
    assert!(login_result(&json!({"status":2,"bot_appid":"12345678","bot_encrypt_secret":STANDARD.encode(tampered)}), &key).is_err());
}

#[test]
fn qr_result_handles_pending_expiry_and_invalid_responses() {
    for status in [json!(0), json!(1), json!("1")] {
        assert!(matches!(
            login_result(&json!({"status":status}), &[0; 32]).unwrap(),
            QrLoginStatus::Pending
        ));
    }
    assert!(matches!(
        login_result(&json!({"status":3}), &[0; 32]).unwrap(),
        QrLoginStatus::Expired
    ));
    for data in [
        json!({}),
        json!({"status":8}),
        json!({"status":2,"bot_appid":"123"}),
        json!({"status":2,"bot_appid":"invalid","bot_encrypt_secret":"sensitive-bad-payload"}),
    ] {
        let error = match login_result(&data, &[0; 32]) {
            Err(error) => error,
            Ok(_) => panic!("Invalid result accepted"),
        };
        assert!(!error.to_string().contains("sensitive-bad-payload"));
    }
}
