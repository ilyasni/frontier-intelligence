# Корневые сертификаты

`russian_trusted_root_ca.crt` — Russian Trusted Root CA (Минцифры). Им подписаны хосты GigaChat
(`ngw.devices.sberbank.ru:9443`, `gigachat.devices.sberbank.ru`, `api.giga.chat`); ни certifi, ни
Debian его не содержат. Используют `gpt2giga-proxy` (монтируется в контейнер) и `admin`
(`/app/config/certs/...`) через `GIGACHAT_CA_BUNDLE_FILE`.

- Источник: `https://gu-st.ru/content/lending/russian_trusted_root_ca_pem.crt`, 2026-09-30.
- SHA-256: `D2:6D:2D:02:31:B7:C3:9F:92:CC:73:85:12:BA:54:10:35:19:E4:40:5D:68:B5:BD:70:3E:97:88:CA:8E:CF:31`
  — совпадает с копией на CT110 (DevOps-Dashboard, скачана 2026-08-25).
- Действует до 2032-02-27. С ним цепочки трёх хостов проверяются (`openssl s_client -CAfile`: код 0),
  без него — код 19.
