//! Amazon Resource Names split into their fields, for the queue ARNs SQS
//! reports and the role ARN an `sqs` store names.

/// The fields of an ARN after its leading `arn`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Arn<'a> {
    pub(crate) service: &'a str,
    pub(crate) region: &'a str,
    pub(crate) account: &'a str,
    pub(crate) resource: &'a str,
}

impl Arn<'_> {
    /// `arn`'s fields, or `None` when it is not six `:`-separated fields led
    /// by `arn`. The partition is not read: the SDK's partition table, not
    /// this check, decides which partitions exist.
    pub(crate) fn parse(arn: &str) -> Option<Arn<'_>> {
        let fields: Vec<&str> = arn.split(':').collect();
        let ["arn", _partition, service, region, account, resource] = fields.as_slice() else {
            return None;
        };
        Some(Arn {
            service,
            region,
            account,
            resource,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins the six fields and the refusals of another count or a missing
    /// `arn` tag.
    #[test]
    fn an_arn_splits_into_its_fields() {
        assert_eq!(
            Arn::parse("arn:aws:iam::111122223333:role/reader"),
            Some(Arn {
                service: "iam",
                region: "",
                account: "111122223333",
                resource: "role/reader",
            })
        );
        for refused in [
            "",
            "arn:aws:iam::111122223333",
            "arn:aws:iam::111122223333:role/a:b",
            "urn:aws:iam::111122223333:role/reader",
        ] {
            assert_eq!(Arn::parse(refused), None, "{refused}");
        }
    }
}
