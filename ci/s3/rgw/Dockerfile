# The `rgw` lane: the newest Ceph release, running Ceph RGW. The store the
# spate-object-store container suites, spate-kafka's notification suite and
# spate-test-support's smoke test boot under `SPATE_S3_LANE=rgw` on the
# `s3-stores` job.
#
# Dependabot follows every stable release. Its `ignore` holds back the next
# major's development and release-candidate tags (x.0.z and x.1.z), one range
# per major.
# ../README.md has the account.

FROM quay.io/ceph/ceph:v21.2.2@sha256:f2b9ba5d37f385a605906d879ff33f680efcd7293f32739305e589a5a3cfdefb
