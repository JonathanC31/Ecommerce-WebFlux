package com.ecommerce.webflux.consumer.adapter;

import com.ecommerce.webflux.model.producto.gateways.ImagenStorageGateway;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.UUID;

@Component
public class StorageAdapter implements ImagenStorageGateway {

    private final boolean gcsEnabled;
    private final String bucketName;
    private final Path localUploadDir;
    private final String publicBaseUrl;

    public StorageAdapter(
            @Value("${app.storage.gcs.enabled:false}") boolean gcsEnabled,
            @Value("${app.storage.gcs.bucket-name:menu-images}") String bucketName,
            @Value("${app.storage.local.dir:uploads}") String localDir,
            @Value("${app.storage.local.public-base-url:http://localhost:8080/uploads}") String publicBaseUrl
    ) {
        this.gcsEnabled = gcsEnabled;
        this.bucketName = bucketName;
        this.localUploadDir = Paths.get(localDir);
        this.publicBaseUrl = publicBaseUrl;
    }

    @Override
    public Mono<String> uploadImage(String originalFileName, String contentType, byte[] content) {
        String safeName = (originalFileName != null ? originalFileName : "imagen.png")
                .replaceAll("[^a-zA-Z0-9._-]", "_");
        String uniqueName = UUID.randomUUID() + "-" + safeName;

        return Mono.fromCallable(() -> {
            if (gcsEnabled) {
                // Usa GOOGLE_APPLICATION_CREDENTIALS del entorno del servidor (cero llaves dentro del repo)
                Storage storage = StorageOptions.getDefaultInstance().getService();
                BlobId blobId = BlobId.of(bucketName, uniqueName);
                BlobInfo blobInfo = BlobInfo.newBuilder(blobId)
                        .setContentType(contentType != null ? contentType : "application/octet-stream")
                        .build();
                storage.create(blobInfo, content);
                return String.format("https://storage.googleapis.com/%s/%s", bucketName, uniqueName);
            }
            Files.createDirectories(localUploadDir);
            Path destination = localUploadDir.resolve(uniqueName);
            Files.write(destination, content);
            return publicBaseUrl.replaceAll("/+$", "") + "/" + uniqueName;
        }).subscribeOn(Schedulers.boundedElastic());
    }
}
