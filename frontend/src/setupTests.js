import "@testing-library/jest-dom/vitest";

// Not defined in tests that opt into the node environment
if (typeof window !== "undefined")
  window.s3f2Settings = {
    apiUrl: "https://api.example.com/Prod/",
    athenaExecutionRole: "S3F2-AthenaExecutionRole",
    cognitoIdentityPool: "eu-west-1:00000000-0000-0000-0000-000000000000",
    cognitoUserPoolId: "eu-west-1_example",
    cognitoUserPoolClientId: "exampleclientid",
    region: "eu-west-1",
    version: "0.0"
  };
