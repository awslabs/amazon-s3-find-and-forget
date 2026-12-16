import Alert from "@cloudscape-design/components/alert";
import Box from "@cloudscape-design/components/box";
import Button from "@cloudscape-design/components/button";
import CopyToClipboard from "@cloudscape-design/components/copy-to-clipboard";
import Link from "@cloudscape-design/components/link";
import Modal from "@cloudscape-design/components/modal";
import SpaceBetween from "@cloudscape-design/components/space-between";
import Tabs from "@cloudscape-design/components/tabs";
import TextContent from "@cloudscape-design/components/text-content";

import JsonView from "./JsonView";

const { athenaExecutionRole, region } = window.s3f2Settings;

const Policy = ({ policy }) => (
  <SpaceBetween size="xs">
    <CopyToClipboard
      copyButtonText="Copy"
      copySuccessText="Policy copied"
      copyErrorText="Policy failed to copy"
      textToCopy={JSON.stringify(policy, null, 2)}
    />
    <JsonView object={policy} />
  </SpaceBetween>
);

const BucketPolicy = ({ accountId, bucket, location, roleArn }) => (
  <SpaceBetween size="s">
    <TextContent>
      <ol>
        <li>
          Open the{" "}
          <Link
            external
            href={`https://s3.console.aws.amazon.com/s3/buckets/${bucket}/?region=${region}&tab=permissions`}
          >
            Bucket Permissions configuration in the S3 AWS Web Console
          </Link>{" "}
          and then choose <strong>Bucket Policy</strong>.
        </li>
        <li>
          Edit the Policy to grant the Athena Query Executor and Data Access IAM
          roles read/write access to the S3 Bucket and then choose{" "}
          <strong>Save</strong>. The following is an example bucket policy:
        </li>
      </ol>
    </TextContent>
    <Policy
      policy={{
        Version: "2012-10-17",
        Statement: [
          {
            Sid: "AllowS3F2Read",
            Effect: "Allow",
            Principal: {
              AWS: [
                `arn:aws:iam::${accountId}:role/${athenaExecutionRole}`,
                roleArn
              ]
            },
            Action: [
              "s3:GetBucket*",
              "s3:GetObject*",
              "s3:ListBucket*",
              "s3:ListMultipartUploadParts"
            ],
            Resource: [`arn:aws:s3:::${bucket}`, `arn:aws:s3:::${location}*`]
          },
          {
            Sid: "AllowS3F2Write",
            Effect: "Allow",
            Principal: { AWS: [roleArn] },
            Action: [
              "s3:AbortMultipartUpload",
              "s3:DeleteObjectVersion",
              "s3:PutObject*"
            ],
            Resource: [`arn:aws:s3:::${bucket}`, `arn:aws:s3:::${location}*`]
          }
        ]
      }}
    />
  </SpaceBetween>
);

const KmsPolicy = ({ accountId, bucket, location, roleArn }) => (
  <SpaceBetween size="s">
    <Alert type="info" header="Additional Permissions">
      If none of the objects stored in <strong>{location}</strong> are encrypted
      with a Customer Managed CMK, you can skip this step.
    </Alert>
    <TextContent>
      <ol>
        <li>
          Open the{" "}
          <Link
            external
            href={`https://console.aws.amazon.com/kms/home?region=${region}#/kms/keys`}
          >
            KMS console
          </Link>{" "}
          and then choose <strong>Key ID</strong> for the key used to encrypt
          objects in the {bucket} bucket.
        </li>
        <li>
          Update the Key Policy to add the Athena Query Executor and Data Access
          IAM roles as <strong>Key users</strong>. If using the policy view,
          here are example statements you can add to the key policy to grant the
          required access:
        </li>
      </ol>
    </TextContent>
    <Policy
      policy={[
        {
          Sid: "AllowS3F2Usage",
          Effect: "Allow",
          Principal: {
            AWS: [
              `arn:aws:iam::${accountId}:role/${athenaExecutionRole}`,
              roleArn
            ]
          },
          Action: [
            "kms:Encrypt",
            "kms:Decrypt",
            "kms:ReEncrypt*",
            "kms:GenerateDataKey*",
            "kms:DescribeKey"
          ],
          Resource: "*"
        },
        {
          Sid: "AllowS3F2Grants",
          Effect: "Allow",
          Principal: {
            AWS: [
              `arn:aws:iam::${accountId}:role/${athenaExecutionRole}`,
              roleArn
            ]
          },
          Action: ["kms:CreateGrant", "kms:ListGrants", "kms:RevokeGrant"],
          Resource: "*",
          Condition: { Bool: { "kms:GrantIsForAWSResource": "true" } }
        }
      ]}
    />
  </SpaceBetween>
);

const BucketPolicyModal = ({
  accountId,
  bucket,
  close,
  error,
  location,
  roleArn,
  show
}) => {
  const props = {
    accountId,
    bucket,
    location: (location || "").replace("s3://", ""),
    roleArn
  };

  return (
    <Modal
      visible={show}
      size="large"
      header="Generate Policies"
      onDismiss={close}
      footer={
        <Box float="right">
          <Button onClick={close}>Close</Button>
        </Box>
      }
    >
      {error ? (
        <Alert type="error" header="An Error Occurred">
          {error}
        </Alert>
      ) : (
        <SpaceBetween size="m">
          <Box variant="p">
            After configuring a data mapper, you need to configure the relevant
            S3 bucket, Customer Managed CMK and IAM policies to enable the
            solution to read and write from/to the bucket. The policy statements
            provided below are examples of how to grant the required access.
          </Box>
          <Tabs
            tabs={[
              {
                id: "bucket",
                label: "Bucket Access",
                content: <BucketPolicy {...props} />
              },
              {
                id: "kms",
                label: "KMS Access",
                content: <KmsPolicy {...props} />
              }
            ]}
          />
        </SpaceBetween>
      )}
    </Modal>
  );
};

export default BucketPolicyModal;
