import { useCallback, useEffect, useState } from "react";
import { getCurrentUser, signOut } from "aws-amplify/auth";
import { Hub } from "aws-amplify/utils";
import Alert from "@cloudscape-design/components/alert";
import AppLayout from "@cloudscape-design/components/app-layout";
import BreadcrumbGroup from "@cloudscape-design/components/breadcrumb-group";
import Button from "@cloudscape-design/components/button";
import Flashbar from "@cloudscape-design/components/flashbar";
import SideNavigation from "@cloudscape-design/components/side-navigation";
import Spinner from "@cloudscape-design/components/spinner";
import TopNavigation from "@cloudscape-design/components/top-navigation";

import {
  DashboardHelp,
  DataMappersHelp,
  DeletionJobDetailsHelp,
  DeletionJobsHelp,
  DeletionQueueHelp,
  NewDataMapperHelp,
  NewDeletionQueueMatchHelp
} from "./components/HelpPanels";
import SignIn from "./components/SignIn";
import Dashboard from "./components/pages/Dashboard";
import DataMappers from "./components/pages/DataMappers";
import DeletionJob from "./components/pages/DeletionJob";
import DeletionJobs from "./components/pages/DeletionJobs";
import DeletionQueue from "./components/pages/DeletionQueue";
import NewDataMapper from "./components/pages/NewDataMapper";
import NewDeletionQueueMatch from "./components/pages/NewDeletionQueueMatch";

import logo from "./aws-logo.svg";
import { repoUrl } from "./utils";
import gateway from "./utils/gateway";
import { currentPath, navigate, usePath } from "./utils/router";

const routes = {
  "/": { title: "Dashboard", Page: Dashboard, Help: DashboardHelp },
  "/data-mappers": {
    title: "Data Mappers",
    Page: DataMappers,
    Help: DataMappersHelp,
    contentType: "table"
  },
  "/data-mappers/new": {
    title: "Create Data Mapper",
    Page: NewDataMapper,
    Help: NewDataMapperHelp,
    parent: "/data-mappers"
  },
  "/queue": {
    title: "Deletion Queue",
    Page: DeletionQueue,
    Help: DeletionQueueHelp,
    contentType: "table"
  },
  "/queue/new": {
    title: "Add a Match to the Deletion Queue",
    Page: NewDeletionQueueMatch,
    Help: NewDeletionQueueMatchHelp,
    parent: "/queue"
  },
  "/jobs": {
    title: "Deletion Jobs",
    Page: DeletionJobs,
    Help: DeletionJobsHelp,
    contentType: "table"
  }
};

const navigationItems = [
  ...["/", "/data-mappers", "/queue", "/jobs"].map(path => ({
    type: "link",
    text: routes[path].title,
    href: `#${path}`
  })),
  { type: "divider" },
  {
    type: "link",
    text: "Report an Issue",
    href: repoUrl("issues"),
    external: true
  }
];

const jobRoute = /^\/jobs\/([^/]+)$/;

const safeDecode = x => {
  try {
    return decodeURIComponent(x);
  } catch (e) {
    return x;
  }
};

const resolveRoute = path => {
  if (routes[path]) return { ...routes[path], path };
  const job = jobRoute.exec(path);
  if (job) {
    const jobId = safeDecode(job[1]);
    return {
      title: jobId,
      Page: DeletionJob,
      Help: DeletionJobDetailsHelp,
      parent: "/jobs",
      path,
      props: { jobId }
    };
  }
  return { ...routes["/"], path: "/" };
};

const identity = {
  href: "#/",
  title: "Amazon S3 Find and Forget",
  logo: { src: logo, alt: "AWS" }
};

// There are no tokens, or Amplify dropped them after one of these errors. Any
// other failure (network, throttling) is transient: the session is still there
const sessionEnded = e =>
  /^(UserUnAuthenticated|NotAuthorized|TokenRevoked|UserNotFound|PasswordResetRequired|UserNotConfirmed|RefreshTokenReuse)Exception/.test(
    e?.name
  );

let flashCount = 0;

const App = () => {
  // undefined: loading, null: signed out
  const [user, setUser] = useState(undefined);
  const [sessionError, setSessionError] = useState(undefined);
  const [flashes, setFlashes] = useState([]);
  const path = usePath();

  const checkUser = useCallback(() => {
    setSessionError(undefined);
    return getCurrentUser()
      .then(setUser)
      .catch(e =>
        sessionEnded(e)
          ? setUser(null)
          : setSessionError(e.message || String(e))
      );
  }, []);

  useEffect(() => {
    checkUser();
    return Hub.listen("auth", ({ payload }) => {
      if (payload.event === "signedIn") checkUser();
      // getCurrentUser would try to refresh the tokens again from here
      if (
        payload.event === "signedOut" ||
        (payload.event === "tokenRefresh_failure" &&
          sessionEnded(payload.data?.error))
      )
        setUser(null);
    });
  }, [checkUser]);

  useEffect(() => {
    setFlashes(items => items.filter(x => x.path === path));
  }, [path]);

  const notify = useCallback((item, targetPath = currentPath()) => {
    const id = item.id || `flash-${++flashCount}`;
    setFlashes(items => [
      ...items.filter(x => x.id !== id),
      { ...item, id, path: targetPath }
    ]);
  }, []);

  if (!user && sessionError)
    return (
      <>
        <TopNavigation identity={identity} />
        <div style={{ maxWidth: 480, margin: "0 auto", padding: "40px 20px" }}>
          <Alert
            type="error"
            header="Unable to check your session"
            action={<Button onClick={checkUser}>Retry</Button>}
          >
            {sessionError}
          </Alert>
        </div>
      </>
    );

  if (user === undefined)
    return (
      <div style={{ padding: 40, textAlign: "center" }}>
        <Spinner size="large" />
      </div>
    );

  if (user === null)
    return (
      <>
        <TopNavigation identity={identity} />
        <SignIn onSignedIn={checkUser} />
      </>
    );

  const route = resolveRoute(path);
  const { Page, Help } = route;
  const parent = route.parent && routes[route.parent];

  return (
    <>
      <div id="top-nav" style={{ position: "sticky", top: 0, zIndex: 1002 }}>
        <TopNavigation
          identity={identity}
          utilities={[
            {
              type: "menu-dropdown",
              text: user.signInDetails?.loginId || user.username,
              iconName: "user-profile",
              items: [{ id: "signout", text: "Sign out" }],
              onItemClick: ({ detail }) => {
                if (detail.id === "signout") {
                  setFlashes([]);
                  signOut();
                }
              }
            }
          ]}
          i18nStrings={{
            overflowMenuTriggerText: "More",
            overflowMenuTitleText: "All",
            overflowMenuBackIconAriaLabel: "Back",
            overflowMenuDismissIconAriaLabel: "Close menu"
          }}
        />
      </div>
      <AppLayout
        headerSelector="#top-nav"
        contentType={route.contentType || "default"}
        navigation={
          <SideNavigation
            header={{ text: "Amazon S3 Find & Forget", href: "#/" }}
            activeHref={`#${route.parent || route.path}`}
            items={navigationItems}
          />
        }
        breadcrumbs={
          <BreadcrumbGroup
            ariaLabel="Breadcrumbs"
            items={[
              { text: "S3 Find & Forget", href: "#/" },
              ...(parent
                ? [{ text: parent.title, href: `#${route.parent}` }]
                : []),
              { text: route.title, href: `#${route.path}` }
            ]}
          />
        }
        notifications={
          <Flashbar
            items={flashes
              .filter(x => x.path === route.path)
              .map(({ path: _, ...item }) => ({
                ...item,
                dismissible: true,
                dismissLabel: "Dismiss",
                onDismiss: () =>
                  setFlashes(items => items.filter(x => x.id !== item.id))
              }))}
          />
        }
        tools={<Help />}
        content={
          <Page
            key={route.path}
            gateway={gateway}
            navigate={navigate}
            notify={notify}
            {...route.props}
          />
        }
        ariaLabels={{
          navigation: "Navigation",
          navigationClose: "Close navigation",
          navigationToggle: "Open navigation",
          notifications: "Notifications",
          tools: "Help",
          toolsClose: "Close help",
          toolsToggle: "Open help"
        }}
      />
    </>
  );
};

export default App;
