# Tablo-1 Kesinti Kontrol Paneli

1. Paket içindeki dosyaları GitHub deposunun köküne koyun.
2. Railway’de depoyu hizmete bağlayıp ilk kaydın bulunduğu dalı seçin.
3. Hizmete bir Railway Volume bağlayın. Bağlama yolu olarak `/data` kullanabilirsiniz. Uygulama Railway’in sağladığı `RAILWAY_VOLUME_MOUNT_PATH` değerini kullanır. Hizmeti tek kopya olarak çalıştırın.
4. Hizmetin Variables bölümüne kendinizin belirlediği en az 12 karakterli `ADMIN_PASSWORD` ve parola yöneticisiyle oluşturduğunuz en az 32 karakterli rastgele `SESSION_SECRET` değerini girin. İsteğe bağlı `ADMIN_USERNAME` varsayılan olarak `omer.avcu` değerini alır.
5. Hizmeti dağıtın ve Public Networking bölümünden bir alan adı oluşturun.
6. Panelde Yönetici girişi ile raporları yükleyin. Hazır olduğunuzda Bağlantıyla görüntülemeyi aç düğmesini kullanın. Bu ayar açıkken bağlantıya sahip herkes seçili dosyalara ve sonuçlara erişebilir.

Önceki tarayıcı veya başka bir sunucudaki raporları buraya yükleyin. Kalıcı arşiv yeni serviste boş başlar. Yönetici parolasını, oturum anahtarını ve kaynak raporları GitHub deposuna eklemeyin.
