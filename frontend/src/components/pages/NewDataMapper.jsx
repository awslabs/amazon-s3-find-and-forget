import { useEffect, useState } from "react";
import Alert from "@cloudscape-design/components/alert";
import Box from "@cloudscape-design/components/box";
import Button from "@cloudscape-design/components/button";
import Checkbox from "@cloudscape-design/components/checkbox";
import Container from "@cloudscape-design/components/container";
import ContentLayout from "@cloudscape-design/components/content-layout";
import Form from "@cloudscape-design/components/form";
import FormField from "@cloudscape-design/components/form-field";
import Header from "@cloudscape-design/components/header";
import Input from "@cloudscape-design/components/input";
import Select from "@cloudscape-design/components/select";
import SpaceBetween from "@cloudscape-design/components/space-between";
import Spinner from "@cloudscape-design/components/spinner";
import Tiles from "@cloudscape-design/components/tiles";

import EmptyState from "../EmptyState";

import {
  formatErrorMessage,
  isEmpty,
  isIdValid,
  isRoleArnValid,
  toggleValue
} from "../../utils";
import { glueSerializer } from "../../utils/glueSerializer";

const { region } = window.s3f2Settings;

const toOption = x => ({ label: x.name, value: x.name });

const ColumnsViewer = ({ allColumns, columns, prefix = "", onToggle }) =>
  allColumns.map(c => {
    const column = `${prefix}${c.name}`;
    return (
      <div key={column}>
        <Checkbox
          checked={columns.includes(column)}
          disabled={!c.canBeIdentifier}
          onChange={({ detail }) => onToggle(column, detail.checked)}
        >
          {c.name} ({c.type})
        </Checkbox>
        {c.children && (
          <Box margin={{ left: "l" }}>
            <ColumnsViewer
              allColumns={c.children}
              columns={columns}
              prefix={`${column}.`}
              onToggle={onToggle}
            />
          </Box>
        )}
      </div>
    );
  });

const NewDataMapper = ({ gateway, navigate }) => {
  const [columns, setColumns] = useState([]);
  const [dataMapperId, setDataMapperId] = useState("");
  const [deletePreviousVersions, setDeletePreviousVersions] = useState(true);
  const [errorDetails, setErrorDetails] = useState(undefined);
  const [existingDataMapperIds, setExistingDataMapperIds] = useState([]);
  const [formState, setFormState] = useState("loading");
  const [glueData, setGlueData] = useState(undefined);
  const [glueDatabase, setGlueDatabase] = useState(undefined);
  const [glueTable, setGlueTable] = useState(undefined);
  const [ignoreObjectNotFoundExceptions, setIgnoreObjectNotFoundExceptions] =
    useState(false);
  const [partitionKeys, setPartitionKeys] = useState([]);
  const [roleArn, setRoleArn] = useState("");
  const [submitClicked, setSubmitClicked] = useState(false);

  const goToDataMappers = () => navigate("/data-mappers");

  const overlappingDataMappers = existingDataMapperIds.includes(dataMapperId);
  const isDataMapperIdValid =
    !overlappingDataMappers && isIdValid(dataMapperId);
  const isColumnsValid = !isEmpty(columns);
  const isRoleValid = isRoleArnValid(roleArn);

  const selectedDatabase = glueData?.databases.find(
    x => x.name === glueDatabase
  );
  const selectedTable = selectedDatabase?.tables.find(
    x => x.name === glueTable
  );

  const isFormValid =
    isDataMapperIdValid && selectedTable && isColumnsValid && isRoleValid;

  const errorText = (isValid, text) =>
    submitClicked && !isValid ? text : undefined;

  const selectTable = (database, name) => {
    const table = database?.tables.find(x => x.name === name);
    setGlueTable(name);
    setPartitionKeys(table ? table.partitionKeys : []);
    setColumns([]);
  };

  const submitForm = async () => {
    setSubmitClicked(true);
    if (!isFormValid) return;

    setErrorDetails(undefined);
    setFormState("saving");
    try {
      const { DataMappers } = await gateway.getDataMappers();
      const ids = DataMappers.map(x => x.DataMapperId);
      setExistingDataMapperIds(ids);
      if (ids.includes(dataMapperId)) return setFormState("initial");

      await gateway.putDataMapper(
        dataMapperId,
        glueDatabase,
        glueTable,
        columns,
        partitionKeys,
        roleArn,
        deletePreviousVersions,
        ignoreObjectNotFoundExceptions,
        selectedTable.format
      );
      setFormState("saved");
    } catch (e) {
      setErrorDetails(formatErrorMessage(e));
      setFormState("initial");
    }
  };

  useEffect(() => {
    const fetchInitialData = async () => {
      try {
        const dataMappers = await gateway.getDataMappers();
        const databases = await gateway.getGlueDatabases();
        const tables = await Promise.all(
          databases.DatabaseList.map(x => gateway.getGlueTables(x.Name))
        );
        setGlueData(glueSerializer(tables));
        setExistingDataMapperIds(
          dataMappers.DataMappers.map(x => x.DataMapperId)
        );
        setFormState("initial");
      } catch (e) {
        setErrorDetails(formatErrorMessage(e));
        setFormState("error");
      }
    };
    fetchInitialData();
  }, [gateway]);

  const returnButton = (
    <Button variant="primary" onClick={goToDataMappers}>
      Return to Data Mappers
    </Button>
  );

  const content = () => {
    if (formState === "loading")
      return (
        <Box textAlign="center">
          <Spinner size="large" />
        </Box>
      );

    if (formState === "error")
      return (
        <SpaceBetween size="l">
          <Alert type="error" header="An error happened">
            {errorDetails}
          </Alert>
          {returnButton}
        </SpaceBetween>
      );

    if (formState === "saved")
      return (
        <SpaceBetween size="l">
          <Alert type="info" header="Action needed">
            You must update the S3 Bucket Policy for the S3 Bucket referenced by
            the data mapper to grant read permission to the IAM role assumed by
            the query executor (e.g. Amazon Athena), and read/write permission
            to the IAM role used by AWS Fargate to perform any required
            deletions. On the Data Mappers page you can see the required
            policies by choosing a Data Mapper from the list and then choosing{" "}
            <strong>Generate Access Policies</strong>.
          </Alert>
          {returnButton}
        </SpaceBetween>
      );

    if (isEmpty(glueData.databases))
      return (
        <Container>
          <EmptyState
            title="No Glue Tables found"
            subtitle={
              <>
                There are no valid Glue Tables available in the current account
                for the region <i>{region}</i>.
              </>
            }
            action={
              <Button
                href={`https://console.aws.amazon.com/glue/home?region=${region}`}
                target="_blank"
                iconName="external"
                iconAlign="right"
              >
                Create a Glue Table in the AWS Glue Console
              </Button>
            }
          />
        </Container>
      );

    return (
      <form
        onSubmit={e => {
          e.preventDefault();
          submitForm();
        }}
      >
        <Form
          errorText={errorDetails}
          actions={
            <SpaceBetween direction="horizontal" size="xs">
              <Button
                variant="link"
                formAction="none"
                onClick={goToDataMappers}
              >
                Cancel
              </Button>
              <Button variant="primary" loading={formState === "saving"}>
                Create Data Mapper
              </Button>
            </SpaceBetween>
          }
        >
          <SpaceBetween size="l">
            <Container
              header={<Header variant="h2">Data Mapper Settings</Header>}
            >
              <FormField
                label="Data Mapper Name"
                description="Input a name for your Data Mapper. Only alphanumeric characters are allowed."
                errorText={errorText(
                  isDataMapperIdValid,
                  overlappingDataMappers
                    ? "A data mapper with this name already exists"
                    : "Enter a name that contains only alphanumeric characters"
                )}
              >
                <Input
                  value={dataMapperId}
                  onChange={({ detail }) => setDataMapperId(detail.value)}
                />
              </FormField>
            </Container>
            <Container header={<Header variant="h2">Query Executor</Header>}>
              <SpaceBetween size="l">
                <FormField label="Query Executor Type">
                  <Tiles
                    columns={2}
                    value="athena"
                    items={[
                      {
                        value: "athena",
                        label: "Athena",
                        description:
                          "Amazon Athena is responsible for the Find operation. AWS Glue is used to catalog data in S3 and maintain metadata such as data structure and partitions."
                      }
                    ]}
                  />
                </FormField>
                <FormField
                  label="AWS Glue Database"
                  description={
                    <>
                      Glue Database in the current account in the{" "}
                      <i>{region}</i> region
                    </>
                  }
                  errorText={errorText(
                    selectedDatabase,
                    "Select a Glue Database"
                  )}
                >
                  <Select
                    placeholder="Select a Glue Database"
                    filteringType="auto"
                    options={glueData.databases.map(toOption)}
                    selectedOption={
                      selectedDatabase ? toOption(selectedDatabase) : null
                    }
                    onChange={({ detail }) => {
                      setGlueDatabase(detail.selectedOption.value);
                      selectTable(undefined, undefined);
                    }}
                  />
                </FormField>
                <FormField
                  label="AWS Glue Table"
                  description={
                    <>
                      Glue Table in the current account in the <i>{region}</i>{" "}
                      region
                    </>
                  }
                  errorText={errorText(selectedTable, "Select a Glue Table")}
                >
                  <Select
                    placeholder="Select a Glue Table"
                    filteringType="auto"
                    disabled={!selectedDatabase}
                    options={(selectedDatabase?.tables || []).map(toOption)}
                    selectedOption={
                      selectedTable ? toOption(selectedTable) : null
                    }
                    onChange={({ detail }) =>
                      selectTable(selectedDatabase, detail.selectedOption.value)
                    }
                  />
                </FormField>
                <FormField label="Format">
                  {selectedTable ? selectedTable.format : "No table selected"}
                </FormField>
                <FormField
                  label="Partition Keys used to generate queries"
                  description={
                    !selectedTable
                      ? "No table selected"
                      : isEmpty(selectedTable.partitionKeys)
                      ? "None - the table is not partitioned"
                      : "To control the granularity of each query, you can select the partition keys to be used in the query phase. If you select none, only one query will be performed for the data mapper. If you select all, more queries will be run to scan each partition of the data separately."
                  }
                >
                  {(selectedTable?.partitionKeys || []).map(pk => (
                    <Checkbox
                      key={pk}
                      checked={partitionKeys.includes(pk)}
                      onChange={({ detail }) =>
                        setPartitionKeys(
                          toggleValue(partitionKeys, pk, detail.checked)
                        )
                      }
                    >
                      {pk}
                    </Checkbox>
                  ))}
                </FormField>
                <FormField
                  label="Columns used to query for matches"
                  description={
                    selectedTable
                      ? "Select one or more columns from the table"
                      : "No table selected"
                  }
                  errorText={errorText(
                    isColumnsValid || !selectedTable,
                    "Select at least one column"
                  )}
                >
                  <ColumnsViewer
                    allColumns={selectedTable ? selectedTable.columns : []}
                    columns={columns}
                    onToggle={(column, checked) =>
                      setColumns(toggleValue(columns, column, checked))
                    }
                  />
                </FormField>
                <FormField
                  label="AWS IAM Role ARN"
                  description="The ARN of the AWS IAM Role that Fargate should assume to perform deletions"
                  errorText={errorText(
                    isRoleValid,
                    "Enter the ARN of an IAM Role named S3F2DataAccessRole"
                  )}
                >
                  <Input
                    autoComplete={false}
                    placeholder="arn:aws:iam::123456789012:role/S3F2DataAccessRole"
                    value={roleArn}
                    onChange={({ detail }) => setRoleArn(detail.value)}
                  />
                </FormField>
                <div>
                  <Checkbox
                    checked={deletePreviousVersions}
                    onChange={({ detail }) =>
                      setDeletePreviousVersions(detail.checked)
                    }
                  >
                    Delete previous object versions after update
                  </Checkbox>
                  <Checkbox
                    checked={ignoreObjectNotFoundExceptions}
                    onChange={({ detail }) =>
                      setIgnoreObjectNotFoundExceptions(detail.checked)
                    }
                  >
                    Ignore object not found exceptions during deletion
                  </Checkbox>
                </div>
              </SpaceBetween>
            </Container>
          </SpaceBetween>
        </Form>
      </form>
    );
  };

  return (
    <ContentLayout
      header={
        <Header variant="h1">
          {formState === "saved"
            ? "Data Mapper successfully created"
            : "Create Data Mapper"}
        </Header>
      }
    >
      {content()}
    </ContentLayout>
  );
};

export default NewDataMapper;
