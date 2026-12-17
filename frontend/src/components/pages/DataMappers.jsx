import { useEffect, useState } from "react";
import { useCollection } from "@cloudscape-design/collection-hooks";
import Button from "@cloudscape-design/components/button";
import Header from "@cloudscape-design/components/header";
import Pagination from "@cloudscape-design/components/pagination";
import SpaceBetween from "@cloudscape-design/components/space-between";
import StatusIndicator from "@cloudscape-design/components/status-indicator";
import Table from "@cloudscape-design/components/table";
import TextFilter from "@cloudscape-design/components/text-filter";

import BucketPolicyModal from "../BucketPolicyModal";
import ConfirmModal from "../ConfirmModal";
import EmptyState from "../EmptyState";

import { formatErrorMessage, isEmpty } from "../../utils";
import { bucketMapper } from "../../utils/glueSerializer";

const columnsText = dm => dm.Columns.join(", ");

const catalogText = ({ QueryExecutorParameters: qep }) =>
  `${qep.DataCatalogProvider}: ${qep.Database}/${qep.Table}`;

const partitionKeysText = ({ QueryExecutorParameters: qep }) => {
  const pk = qep.PartitionKeys;
  return pk ? (isEmpty(pk) ? "None" : pk.join(", ")) : "ALL";
};

const displayedText = dm => [
  dm.DataMapperId,
  columnsText(dm),
  dm.Format,
  dm.QueryExecutor,
  catalogText(dm),
  partitionKeysText(dm),
  dm.Bucket.error || dm.Bucket.location
];

const columnDefinitions = [
  {
    id: "name",
    header: "Name",
    cell: dm => dm.DataMapperId,
    sortingField: "DataMapperId",
    isRowHeader: true
  },
  { id: "columns", header: "Columns", cell: columnsText },
  {
    id: "format",
    header: "Format",
    cell: dm => dm.Format,
    sortingField: "Format"
  },
  { id: "executor", header: "Query Executor", cell: dm => dm.QueryExecutor },
  {
    id: "parameters",
    header: "Query Executor Parameters",
    cell: dm => (
      <>
        {catalogText(dm)}
        <br />
        (partition keys: {partitionKeysText(dm)})
      </>
    )
  },
  {
    id: "location",
    header: "Location",
    cell: dm =>
      dm.Bucket.error ? (
        <StatusIndicator type="error">{dm.Bucket.error}</StatusIndicator>
      ) : (
        dm.Bucket.location
      )
  }
];

const DataMappers = ({ gateway, navigate, notify }) => {
  const [accountId, setAccountId] = useState("<AWS::ACCOUNT_ID>");
  const [dataMappers, setDataMappers] = useState([]);
  const [deleteInProgress, setDeleteInProgress] = useState(false);
  const [deleting, setDeleting] = useState(false);
  const [loading, setLoading] = useState(true);
  const [refreshCount, setRefreshCount] = useState(0);
  const [showingBucketPolicy, showBucketPolicy] = useState(false);

  const notifyError = e =>
    notify({
      type: "error",
      header: "An Error Occurred",
      content: formatErrorMessage(e)
    });

  const refreshDataMappers = () => {
    actions.setSelectedItems([]);
    setLoading(true);
    setRefreshCount(x => x + 1);
  };

  const deleteDataMapper = async () => {
    setDeleteInProgress(true);
    try {
      await gateway.deleteDataMapper(selected.DataMapperId);
      notify({
        type: "success",
        content: `Data Mapper ${selected.DataMapperId} deleted`
      });
      refreshDataMappers();
    } catch (e) {
      notifyError(e);
    } finally {
      setDeleteInProgress(false);
      setDeleting(false);
    }
  };

  useEffect(() => {
    const fetchDataMappers = async () => {
      try {
        const [mappers, identity] = await Promise.all([
          gateway.getDataMappers(),
          gateway.getAccountId()
        ]);

        const tryGetTable = async (db, table) => {
          try {
            return await gateway.getGlueTable(db, table);
          } catch (e) {
            return {
              Table: { DatabaseName: db, Name: table },
              error: `Glue API Error: ${
                e.response?.data?.__type || "Unknown Error"
              }`
            };
          }
        };

        const tableDetails = await Promise.all(
          mappers.DataMappers.map(dm =>
            tryGetTable(
              dm.QueryExecutorParameters.Database,
              dm.QueryExecutorParameters.Table
            )
          )
        );
        const bucketLocations = bucketMapper(tableDetails);

        setAccountId(
          identity.GetCallerIdentityResponse.GetCallerIdentityResult.Account
        );
        setDataMappers(
          mappers.DataMappers.map(dm => {
            const { Database, Table } = dm.QueryExecutorParameters;
            return { ...dm, Bucket: bucketLocations[`${Database}/${Table}`] };
          })
        );
      } catch (e) {
        notifyError(e);
      } finally {
        setLoading(false);
      }
    };
    fetchDataMappers();
  }, [gateway, refreshCount]);

  const createButton = (
    <Button variant="primary" onClick={() => navigate("/data-mappers/new")}>
      Create Data Mapper
    </Button>
  );

  const { items, actions, collectionProps, filterProps, paginationProps } =
    useCollection(dataMappers, {
      filtering: {
        // The default filter ignores arrays and nested objects
        filteringFunction: (dm, text) =>
          displayedText(dm).some(x =>
            String(x ?? "")
              .toLowerCase()
              .includes(text.toLowerCase())
          ),
        empty: (
          <EmptyState
            title="No Data Mappers"
            subtitle="No Data Mappers to display"
            action={createButton}
          />
        ),
        noMatch: (
          <EmptyState
            title="No matches"
            subtitle="No Data Mappers match the filter"
            action={
              <Button onClick={() => actions.setFiltering("")}>
                Clear filter
              </Button>
            }
          />
        )
      },
      pagination: { pageSize: 10 },
      // The selection is dropped when a filter or a page change hides the row
      selection: { trackBy: "DataMapperId" },
      sorting: { defaultState: { sortingColumn: columnDefinitions[0] } }
    });

  const selected = collectionProps.selectedItems[0];

  return (
    <>
      <Table
        {...collectionProps}
        variant="full-page"
        stickyHeader
        wrapLines
        items={items}
        columnDefinitions={columnDefinitions}
        selectionType="single"
        ariaLabels={{
          selectionGroupLabel: "Data Mapper selection",
          itemSelectionLabel: (_, dm) => `Select ${dm.DataMapperId}`
        }}
        loading={loading}
        loadingText="Loading Data Mappers"
        header={
          <Header
            variant="awsui-h1-sticky"
            counter={`(${dataMappers.length})`}
            actions={
              <SpaceBetween direction="horizontal" size="xs">
                <Button
                  iconName="refresh"
                  ariaLabel="Refresh"
                  onClick={refreshDataMappers}
                />
                <Button
                  disabled={!selected}
                  onClick={() => showBucketPolicy(true)}
                >
                  Generate Access Policies
                </Button>
                <Button disabled={!selected} onClick={() => setDeleting(true)}>
                  Delete
                </Button>
                {createButton}
              </SpaceBetween>
            }
          >
            Data Mappers
          </Header>
        }
        filter={
          <TextFilter
            {...filterProps}
            filteringAriaLabel="Find Data Mappers"
            filteringPlaceholder="Find Data Mappers"
          />
        }
        pagination={<Pagination {...paginationProps} />}
      />
      {selected && (
        <>
          <ConfirmModal
            visible={deleting}
            header={`Delete ${selected.DataMapperId}`}
            confirmLabel="Delete Data Mapper"
            loading={deleteInProgress}
            onCancel={() => setDeleting(false)}
            onConfirm={deleteDataMapper}
          >
            Are you sure you want to delete <i>{selected.DataMapperId}</i>?
          </ConfirmModal>
          <BucketPolicyModal
            accountId={accountId}
            bucket={selected.Bucket.bucket}
            close={() => showBucketPolicy(false)}
            error={selected.Bucket.error}
            location={selected.Bucket.location}
            roleArn={selected.RoleArn}
            show={showingBucketPolicy}
          />
        </>
      )}
    </>
  );
};

export default DataMappers;
