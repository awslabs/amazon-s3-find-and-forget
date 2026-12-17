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
import RadioGroup from "@cloudscape-design/components/radio-group";
import SpaceBetween from "@cloudscape-design/components/space-between";
import Spinner from "@cloudscape-design/components/spinner";
import Tiles from "@cloudscape-design/components/tiles";

import {
  formatErrorMessage,
  isEmpty,
  isUndefined,
  sortBy,
  toggleValue
} from "../../utils";

const NewDeletionQueueMatch = ({ gateway, navigate, notify }) => {
  const [compositeMatchDataMapper, setCompositeMatchDataMapper] =
    useState(undefined);
  const [compositeMatchId, setCompositeMatchId] = useState({});
  const [dataMappers, setDataMappers] = useState(undefined);
  const [dataMappersMode, setDataMappersMode] = useState("all");
  const [errorDetails, setErrorDetails] = useState(undefined);
  const [formState, setFormState] = useState("loading");
  const [matchId, setMatchId] = useState("");
  const [matchType, setMatchType] = useState("simple");
  const [selectedDataMappers, setSelectedDataMappers] = useState([]);
  const [submitClicked, setSubmitClicked] = useState(false);

  const goToDeletionQueue = () => navigate("/queue");

  const allMappers = dataMappersMode === "all";
  const simpleMatchType = matchType === "simple";
  const isMatchIdValid = !isEmpty(matchId);
  const isSelectedDataMappersValid = !isEmpty(selectedDataMappers);
  const isCompositeMatchIdValid = !isEmpty(Object.keys(compositeMatchId));

  const isFormValid = simpleMatchType
    ? isMatchIdValid && (allMappers || isSelectedDataMappersValid)
    : !isUndefined(compositeMatchDataMapper) && isCompositeMatchIdValid;

  const dataMappersForCompositeMatches = (dataMappers || []).filter(
    x => x.Columns.length > 1
  );

  const errorText = (isValid, text) =>
    submitClicked && !isValid ? text : undefined;

  const selectMatchType = type => {
    setMatchType(type);
    setSubmitClicked(false);
    setMatchId("");
    setDataMappersMode("all");
    setSelectedDataMappers([]);
    setCompositeMatchDataMapper(undefined);
    setCompositeMatchId({});
  };

  const selectColumn = (column, selected) => {
    const { [column]: _, ...others } = compositeMatchId;
    setCompositeMatchId(selected ? { ...others, [column]: "" } : others);
  };

  const submitForm = async () => {
    setSubmitClicked(true);
    if (!isFormValid) return;

    setErrorDetails(undefined);
    setFormState("saving");
    try {
      if (simpleMatchType) {
        const dm = allMappers ? undefined : selectedDataMappers;
        await gateway.enqueueSimple(matchId, dm);
      } else {
        await gateway.enqueueComposite(
          compositeMatchId,
          compositeMatchDataMapper
        );
      }
      notify(
        { type: "success", content: "Match added to the Deletion Queue" },
        "/queue"
      );
      goToDeletionQueue();
    } catch (e) {
      setErrorDetails(formatErrorMessage(e));
      setFormState("initial");
    }
  };

  useEffect(() => {
    gateway
      .getDataMappers()
      .then(({ DataMappers }) => {
        setDataMappers(sortBy(DataMappers, "DataMapperId"));
        setFormState("initial");
      })
      .catch(e => {
        setErrorDetails(formatErrorMessage(e));
        setFormState("error");
      });
  }, [gateway]);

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
          <Button variant="primary" onClick={goToDeletionQueue}>
            Return to the Deletion Queue
          </Button>
        </SpaceBetween>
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
                onClick={goToDeletionQueue}
              >
                Cancel
              </Button>
              <Button variant="primary" loading={formState === "saving"}>
                Add Item to the Deletion Queue
              </Button>
            </SpaceBetween>
          }
        >
          <Container
            header={<Header variant="h2">Insert Match Details</Header>}
          >
            <SpaceBetween size="l">
              <FormField label="Match Type" stretch>
                <Tiles
                  columns={2}
                  value={matchType}
                  onChange={({ detail }) => selectMatchType(detail.value)}
                  items={[
                    {
                      value: "simple",
                      label: "Simple",
                      description:
                        "A value to be matched against any column identifier of one or more data mappers"
                    },
                    ...(isEmpty(dataMappersForCompositeMatches)
                      ? []
                      : [
                          {
                            value: "composite",
                            label: "Composite",
                            description:
                              "One or more values to be matched against specific column identifiers of a multi-column based data mapper"
                          }
                        ])
                  ]}
                />
              </FormField>
              {simpleMatchType && (
                <SpaceBetween size="l">
                  <FormField
                    label="Match"
                    description="This is the value that will be used to identify the rows to be deleted"
                    errorText={errorText(isMatchIdValid, "Enter a match")}
                  >
                    <Input
                      autoComplete={false}
                      value={matchId}
                      onChange={({ detail }) => setMatchId(detail.value)}
                    />
                  </FormField>
                  <FormField label="Data Mappers">
                    <RadioGroup
                      value={dataMappersMode}
                      onChange={({ detail }) => {
                        setDataMappersMode(detail.value);
                        setSelectedDataMappers([]);
                      }}
                      items={[
                        {
                          value: "all",
                          label: "All Data Mappers",
                          description:
                            "During a Deletion Job, we will search for a match in all Data Mappers"
                        },
                        ...(isEmpty(dataMappers)
                          ? []
                          : [
                              {
                                value: "select",
                                label: "Select your Data Mappers",
                                description:
                                  "During a Deletion Job, we will search for a match in one or more specific Data Mappers"
                              }
                            ])
                      ]}
                    />
                  </FormField>
                  {!allMappers && (
                    <FormField
                      label="Selected Data Mappers"
                      description="Select all the Data Mappers that apply to the current match. You must select at least one Data Mapper from this list."
                      errorText={errorText(
                        isSelectedDataMappersValid,
                        "Select at least one Data Mapper"
                      )}
                    >
                      {dataMappers.map(({ DataMapperId: id }) => (
                        <Checkbox
                          key={id}
                          checked={selectedDataMappers.includes(id)}
                          onChange={({ detail }) =>
                            setSelectedDataMappers(
                              toggleValue(
                                selectedDataMappers,
                                id,
                                detail.checked
                              )
                            )
                          }
                        >
                          {id}
                        </Checkbox>
                      ))}
                    </FormField>
                  )}
                </SpaceBetween>
              )}
              {!simpleMatchType && (
                <SpaceBetween size="l">
                  <FormField
                    label="Data Mapper"
                    description="Select the Data Mapper that applies to the current matches. For a composite Match Id, you can only use Data Mappers with more than one column identifier."
                    errorText={errorText(
                      !isUndefined(compositeMatchDataMapper),
                      "Select a Data Mapper"
                    )}
                  >
                    <RadioGroup
                      value={compositeMatchDataMapper || null}
                      onChange={({ detail }) => {
                        setCompositeMatchDataMapper(detail.value);
                        setCompositeMatchId({});
                      }}
                      items={dataMappersForCompositeMatches.map(x => ({
                        value: x.DataMapperId,
                        label: x.DataMapperId
                      }))}
                    />
                  </FormField>
                  {compositeMatchDataMapper && (
                    <FormField
                      label="Columns"
                      description="Select all the columns (at least one) that you want to map to a match, and then provide a value for each of them. Empty is a valid value."
                      errorText={errorText(
                        isCompositeMatchIdValid,
                        "Select at least one column"
                      )}
                    >
                      <SpaceBetween size="xs">
                        {dataMappersForCompositeMatches
                          .find(
                            x => x.DataMapperId === compositeMatchDataMapper
                          )
                          .Columns.map(column => (
                            <div key={column}>
                              <Checkbox
                                checked={column in compositeMatchId}
                                onChange={({ detail }) =>
                                  selectColumn(column, detail.checked)
                                }
                              >
                                {column}
                              </Checkbox>
                              {column in compositeMatchId && (
                                <Input
                                  autoComplete={false}
                                  ariaLabel={`Value for ${column}`}
                                  value={compositeMatchId[column]}
                                  onChange={({ detail }) =>
                                    setCompositeMatchId({
                                      ...compositeMatchId,
                                      [column]: detail.value
                                    })
                                  }
                                />
                              )}
                            </div>
                          ))}
                      </SpaceBetween>
                    </FormField>
                  )}
                </SpaceBetween>
              )}
            </SpaceBetween>
          </Container>
        </Form>
      </form>
    );
  };

  return (
    <ContentLayout
      header={
        <Header
          variant="h1"
          description="Items added to the Deletion Queue are picked for deletion on the next Deletion Job. Once the Deletion Job succeeds, the item is automatically deleted from the queue. If any issue happens during the Deletion Job, the item stays in the queue."
        >
          Add a Match to the Deletion Queue
        </Header>
      }
    >
      {content()}
    </ContentLayout>
  );
};

export default NewDeletionQueueMatch;
