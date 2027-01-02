# Copyright 2027 The PyAthena authors
#
# Licensed under the MIT License.
# See LICENSE or https://opensource.org/licenses/MIT.
#
# SPDX-License-Identifier: MIT

# The image that scripts/aws-emulator.sh runs: AWS publishes packages, but no
# image.
FROM public.ecr.aws/amazonlinux/amazonlinux:2023-minimal
# The release of AWS Emulator, and the SHA-256 of its package for each
# architecture. Update the three together.
ARG EMULATOR_VERSION=1.0.1632
ARG SHA256_X86_64=b385f102280eb952d962291e187396dfa9ec0cd92ef3951eda2a9722d492a1fa
ARG SHA256_AARCH64=4e24eb72a4d10f12662bebb1bee79156273cf178f080f2cdcf4b032ad6494c87
# The SHA-256 of the package of another EMULATOR_VERSION.
ARG EMULATOR_SHA256
RUN set -e; \
    arch=$(uname -m); \
    case "$arch" in x86_64) sum=$SHA256_X86_64 ;; *) sum=$SHA256_AARCH64 ;; esac; \
    sum=${EMULATOR_SHA256:-$sum}; \
    curl -fsSL -o /tmp/emulator.rpm "https://downloads.aws.com/aws-emulator/packages/aws-emulator/LTS/aws-emulator-$EMULATOR_VERSION-1-$arch.rpm"; \
    echo "$sum  /tmp/emulator.rpm" | sha256sum -c -; \
    rpm -i /tmp/emulator.rpm; \
    rm /tmp/emulator.rpm
USER 1000
ENV HOME=/tmp EMULATOR_BIND_ADDRESS=0.0.0.0 EMULATOR_TELEMETRY=off
ENTRYPOINT ["aws-emulator"]
