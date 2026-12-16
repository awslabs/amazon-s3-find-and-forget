import Box from "@cloudscape-design/components/box";

const JsonView = ({ object }) => (
  <div style={{ overflowX: "auto" }}>
    <Box variant="pre">{JSON.stringify(object, null, 2)}</Box>
  </div>
);

export default JsonView;
