# syntax=docker/dockerfile:1
# Test only. Use the same upstream releases as the former Docker Hub
# images. BuildKit downloads only the target architecture's binaries.
FROM scratch AS binaries-amd64
ADD --checksum=sha256:88182336ab5793488f2caad54846056b330f0dcb5c488b60d52434beeebae3ca https://github.com/minio/minio/releases/download/RELEASE.2024-12-18T13-15-44Z/minio.linux-amd64.RELEASE.2024-12-18T13-15-44Z /minio
ADD --checksum=sha256:0312010a9d0aa7a52b4dfb14330f289ee4e295def80b3a3f530d4f38c1b71da0 https://github.com/minio/mc/releases/download/RELEASE.2024-11-21T17-21-54Z/mc.linux-amd64.RELEASE.2024-11-21T17-21-54Z /mc

FROM scratch AS binaries-arm64
ADD --checksum=sha256:455c9b3093b7c1e6153c85cfd745c7c401a92497346ba24dbe45775c7b3ab1cd https://github.com/minio/minio/releases/download/RELEASE.2024-12-18T13-15-44Z/minio.linux-arm64.RELEASE.2024-12-18T13-15-44Z /minio
ADD --checksum=sha256:a6b0b36ccd4674524674a032d10b1a474ffe4187e93d83f53560092c86c57ac4 https://github.com/minio/mc/releases/download/RELEASE.2024-11-21T17-21-54Z/mc.linux-arm64.RELEASE.2024-11-21T17-21-54Z /mc

FROM binaries-${TARGETARCH} AS binaries
FROM curlimages/curl:8.11.0
COPY --from=binaries --chmod=755 /minio /mc /usr/local/bin/
ENV HOME=/tmp
ENTRYPOINT ["minio"]
