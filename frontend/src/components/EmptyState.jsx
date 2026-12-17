import Box from "@cloudscape-design/components/box";
import SpaceBetween from "@cloudscape-design/components/space-between";

const EmptyState = ({ title, subtitle, action }) => (
  <Box textAlign="center" color="inherit" margin={{ vertical: "xs" }}>
    <SpaceBetween size="xs">
      <div>
        <Box variant="strong" color="inherit">
          {title}
        </Box>
        {subtitle && (
          <Box variant="p" color="inherit">
            {subtitle}
          </Box>
        )}
      </div>
      {action}
    </SpaceBetween>
  </Box>
);

export default EmptyState;
