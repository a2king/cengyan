import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import Editor from '@monaco-editor/react';
import type { OnMount } from '@monaco-editor/react';
import {
  Alert,
  App as AntApp,
  Avatar,
  Button,
  Card,
  Col,
  ConfigProvider,
  Empty,
  Form,
  Input,
  Layout,
  Menu,
  Modal,
  Row,
  InputNumber,
  Select,
  Space,
  Spin,
  Statistic,
  Table,
  Tabs,
  Tag,
  Tooltip,
  Typography,
  message,
  notification,
} from 'antd';
import type { FormInstance, MenuProps, TableProps, TabsProps } from 'antd';
import {
  Activity,
  AlertCircle,
  Boxes,
  Check,
  ChevronRight,
  CircleUserRound,
  Code2,
  Database,
  DatabaseZap,
  Download,
  FolderKanban,
  Copy,
  Gauge,
  GitBranch,
  KeyRound,
  Layers3,
  LogOut,
  Plus,
  RefreshCw,
  Search,
  Server,
  Table2,
  Trash2,
  UserCog,
  Workflow,
} from 'lucide-react';
import { CengyanApi, escapeIdent, graphFromRows, rowsAsObjects, storage } from './api';
import { ClusterApi } from './clusterApi';
import type { SetupStatus } from './clusterApi';
import { ChangePasswordModal, PASSWORD_RULES, ROLE_TEXT, UsersPage } from './UsersPage';
import { ReplicaPanel } from './ReplicaPanel';
import { ClusterConsole } from './cluster/ClusterConsole';
import { QueryGraph } from './QueryGraph';
import { OpsDashboard } from './ops/OpsDashboard';
import type { GraphSpace, IndexRow, QueryResponse, SessionInfo, StatsRow, TypeProperty, TypeRow } from './types';

const { Header, Sider, Content } = Layout;
const { Title, Text, Paragraph } = Typography;

const TYPES = ['BOOL', 'INT64', 'DOUBLE', 'STRING', 'DATETIME'];

function mentionsMissingGraph(error: unknown, name: string): boolean {
  if (!(error instanceof Error) || !name) return false;
  return error.message.includes(`图已删除：${name}`) || error.message.includes(`图不存在：${name}`);
}
const GRAPH_ID_TYPES = [
  { value: 'INT64', label: 'INT64（整数）' },
  { value: 'STRING', label: 'STRING（字符串）' },
];

function graphKeySpec(idType?: string, idLength?: number) {
  const stringId = (idType || 'INT64').toUpperCase() === 'STRING';
  if (!stringId) return { sqlType: 'INT64', length: 64, label: 'INT64', clause: 'ID INT64' };
  const length = Math.min(64, idLength && idLength > 0 ? idLength : 64);
  return { sqlType: 'STRING', length, label: `STRING(${length})`, clause: `ID STRING(${length})` };
}
const DEFAULT_QUERY = '';
const LEGACY_SAMPLE_QUERY = "MATCH (a:Person)-[e:knows]->(b) RETURN a, e, b";
// Keep the Studio interaction limits explicit for the table and graph result views.
const MAX_TABLE_ROWS = 200;
const MAX_GRAPH_NODES = 200;
const MAX_GRAPH_EDGES = 500;
const PERMISSION_LABEL = '用户权限';
const CONFIRM_INPUT_PREFIX = '输入 ';
const CONFIRM_INPUT_SUFFIX = ' 确认';
const COMPATIBILITY_MARKER = [
  'MAX_TABLE_ROWS = 200',
  'MAX_GRAPH_NODES = 200',
  'MAX_GRAPH_EDGES = 500',
  'function canWrite(',
  PERMISSION_LABEL,
  CONFIRM_INPUT_PREFIX,
  CONFIRM_INPUT_SUFFIX,
].join('; ');

/** 角色线性三级 read < write < admin（docs/user-permissions.md）。 */
const ROLE_LEVEL: Record<string, number> = { read: 1, write: 2, admin: 3 };
/** 能改数据（write 及以上）。 */
function canWrite(role: string) { return (ROLE_LEVEL[role] ?? 0) >= ROLE_LEVEL.write; }
/** 管理员：DDL、用户管理、集群管理。 */
function isAdmin(role: string) { return role === 'admin'; }

type NavKey = 'graph' | 'gql' | 'running' | 'ops' | 'cluster' | 'users';

const NAV_ROUTES: Record<NavKey, string> = {
  graph: '/graph',
  gql: '/gql',
  running: '/running',
  ops: '/ops',
  cluster: '/cluster',
  users: '/users',
};
/** root 本地会话（数据库不可用）只能使用的页面。 */
const LOCAL_NAVS: NavKey[] = ['cluster', 'ops'];

function normalizePath(pathname: string) {
  const path = pathname.replace(/\/+$/, '');
  return path || '/';
}

function navFromPath(pathname: string): NavKey | null {
  const path = normalizePath(pathname);
  const match = (Object.entries(NAV_ROUTES) as Array<[NavKey, string]>).find(([, route]) => route === path);
  return match?.[0] ?? (path === '/' ? 'graph' : null);
}

function rememberNav(nav: NavKey, replace = false) {
  const path = NAV_ROUTES[nav];
  if (normalizePath(window.location.pathname) === path) return;
  const update = replace ? window.history.replaceState : window.history.pushState;
  update.call(window.history, { nav }, '', path);
}
type GraphTab = 'nodes' | 'rels' | 'indexes' | 'stats' | 'aliases' | 'replicas';

export function App() {
  const [session, setSession] = useState<SessionInfo | null>(() => storage.loadSession());
  const apiRef = useRef<CengyanApi | undefined>(undefined);
  if (!apiRef.current) {
    apiRef.current = new CengyanApi(session?.session || '', (nextSession) => {
      setSession((previous) => {
      if (!previous || previous.session === nextSession) return previous;
      return { ...previous, session: nextSession };
    });
    }, handleLogout);
  }
  const api = apiRef.current;
  const [activeNav, setActiveNav] = useState<NavKey>(() => navFromPath(window.location.pathname) ?? 'graph');
  const [graphView, setGraphView] = useState<'spaces' | 'workspace'>('spaces');
  const [createGraphOpen, setCreateGraphOpen] = useState(false);
  const [graphTab, setGraphTab] = useState<GraphTab>('nodes');
  const [currentGraph, setCurrentGraph] = useState(storage.loadGraph());
  const [indexBuilding, setIndexBuilding] = useState(false);
  const [spaces, setSpaces] = useState<GraphSpace[]>([]);
  const [loadingSpaces, setLoadingSpaces] = useState(false);
  const [bootError, setBootError] = useState('');
  const [initialized, setInitialized] = useState(false);
  const [gqlMounted, setGqlMounted] = useState(false);
  const [inflightQuery, setInflightQuery] = useState('');
  const [graphMaxNodes, setGraphMaxNodes] = useState(2000);
  const [tableMaxNodes, setTableMaxNodes] = useState(2000);
  const opsRefresh = useRef<() => void>(() => {});
  const [opsRefreshing, setOpsRefreshing] = useState(false);
  const bindOpsRefresh = useCallback((refresh: () => void, refreshing: boolean) => {
    opsRefresh.current = refresh;
    setOpsRefreshing(refreshing);
  }, []);
  const [clusterManaged, setClusterManaged] = useState(false);
  const [passwordOpen, setPasswordOpen] = useState(false);
  const clusterApiRef = useRef<ClusterApi | undefined>(undefined);
  if (!clusterApiRef.current) {
    clusterApiRef.current = new ClusterApi(() => apiRef.current?.token() || '');
    clusterApiRef.current.onUnauthorized = () => handleLogout();
  }
  const clusterApi = clusterApiRef.current;
  const [messageApi, contextHolder] = message.useMessage();
  const [notificationApi, notificationContextHolder] = notification.useNotification();

  function handleLogout() {
    void apiRef.current?.logout();
    apiRef.current?.setGraph('');
    storage.clearSession();
    setSession(null);
    setCurrentGraph('');
    setSpaces([]);
  }

  const refreshSpaces = useCallback(async () => {
    if (!session) return;
    if (session.local) { setInitialized(true); return; }
    setLoadingSpaces(true);
    setBootError('');
    const load = async () => {
      const [graphsResponse, aliasesResponse] = await Promise.all([
        api.query('SHOW GRAPHS'),
        api.query('SHOW ALIASES'),
      ]);
      const graphs = graphFromRows(graphsResponse);
      const aliases = rowsAsObjects<{ alias: string; graph: string }>(aliasesResponse);
      const aliasMap = new Map<string, string[]>();
      aliases.forEach((alias) => {
        const list = aliasMap.get(alias.graph) || [];
        list.push(alias.alias);
        aliasMap.set(alias.graph, list);
      });
      return { graphs, spaces: graphs.map((graph) => ({ ...graph, aliases: aliasMap.get(graph.name) || [] })) };
    };
    const releaseMissingGraph = () => {
      api.setGraph('');
      setCurrentGraph('');
      setGraphView('spaces');
    };
    let listed = false;
    try {
      let loaded: Awaited<ReturnType<typeof load>>;
      try {
        loaded = await load();
      } catch (error) {
        const selected = currentGraph || api.currentGraph();
        if (!selected || !mentionsMissingGraph(error, selected)) throw error;
        releaseMissingGraph();
        loaded = await load();
      }
      setSpaces(loaded.spaces);
      listed = true;
      const selected = currentGraph || api.currentGraph();
      if (selected && loaded.graphs.some((graph) => graph.name === selected)) {
        if (!currentGraph) setCurrentGraph(selected);
        await api.query(`USE ${escapeIdent(selected)}`);
      } else if (selected) {
        releaseMissingGraph();
      }
    } catch (error) {
      const messageText = error instanceof Error ? error.message : '无法读取图空间';
      const selected = currentGraph || api.currentGraph();
      if (selected && mentionsMissingGraph(error, selected)) releaseMissingGraph();
      if (listed && mentionsMissingGraph(error, selected)) return;
      setBootError(messageText);
      if (messageText.includes('UNAUTHENTICATED') || messageText.includes('请先登录')) {
        handleLogout();
      }
    } finally {
      setLoadingSpaces(false);
      setInitialized(true);
    }
  }, [api, currentGraph, session]);

  useEffect(() => {
    if (session) void refreshSpaces();
  }, [session, refreshSpaces]);

  useEffect(() => {
    if (!session) return undefined;
    let active = true;
    const validate = () => {
      if (active) void api.checkSession().catch(() => {
        // 网络暂时不可用时保留当前页面；FORBIDDEN 会由 API 统一触发登出。
      });
    };
    validate();
    const timer = window.setInterval(validate, 60_000);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, [api, session]);

  useEffect(() => {
    void api.config().then((config) => {
      setGraphMaxNodes(config.graphMaxNodes);
      setTableMaxNodes(config.tableMaxNodes);
      setClusterManaged(Boolean(config.clusterManaged));
    }).catch(() => {
      // 使用前端默认值，配置接口不可用时不影响查询工作台。
    });
  }, [api]);

  useEffect(() => {
    if (navFromPath(window.location.pathname) == null || normalizePath(window.location.pathname) === '/') {
      rememberNav(navFromPath(window.location.pathname) ?? 'graph', true);
    }
    const onPop = () => {
      const next = navFromPath(window.location.pathname) ?? 'graph';
      setActiveNav(next);
      if (next === 'graph') setGraphView('spaces');
    };
    window.addEventListener('popstate', onPop);
    return () => window.removeEventListener('popstate', onPop);
  }, []);

  useEffect(() => {
    if (activeNav === 'gql') setGqlMounted(true);
  }, [activeNav]);

  useEffect(() => {
    if (initialized) void import('./monaco');
  }, [initialized]);

  const handleLogin = async (info: SessionInfo) => {
    storage.saveSession(info);
    setSession(info);
    api.setGraph('');
    setCurrentGraph('');
    setGraphView('spaces');
    let next = navFromPath(window.location.pathname) ?? 'graph';
    if (info.local && !LOCAL_NAVS.includes(next)) next = clusterManaged ? 'cluster' : 'ops';
    setActiveNav(next);
    rememberNav(next, true);
    if (info.local) messageApi.warning('数据库不可用，已用 root 本地登录：只能使用集群管理和运维监控');
    else messageApi.success('已连接到图数据库');
  };

  const selectGraph = async (name: string, openWorkspace = false) => {
    try {
      await api.query(`USE ${escapeIdent(name)}`);
      setCurrentGraph(name);
      storage.saveGraph(name);
      if (openWorkspace) {
        setActiveNav('graph');
        rememberNav('graph');
        setGraphView('workspace');
        setGraphTab('nodes');
      }
      messageApi.success(`已切换到 ${name}`);
    } catch (error) {
      messageApi.error(error instanceof Error ? error.message : '切换图空间失败');
      throw error;
    }
  };

  const switchGraphFromEditor = (name: string) => {
    api.setGraph(name);
    setCurrentGraph(name);
    notificationApi.success({
      message: '图空间已切换',
      description: `已切换 ${name} 图空间`,
      placement: 'topRight',
      duration: 3,
    });
  };

  const admin = Boolean(session && isAdmin(session.role));
  const local = Boolean(session?.local);
  const allMenuItems: MenuProps['items'] = [
    {
      key: 'graph',
      icon: <Workflow size={18} />,
      label: <span className="menu-label"><span>图模式</span><small>空间与 schema</small></span>,
    },
    {
      key: 'gql',
      icon: <Code2 size={18} />,
      label: <span className="menu-label"><span>GQL</span><small>查询工作台</small></span>,
    },
    {
      key: 'running',
      icon: <Activity size={18} />,
      label: <span className="menu-label"><span>运行查询</span><small>{admin ? '所有人正在执行的语句' : '我正在执行的语句'}</small></span>,
    }, {
      key: 'ops',
      icon: <Server size={18} />,
      label: <span className="menu-label"><span>集群运维</span><small>实时资源与拓扑</small></span>,
    },
    ...(clusterManaged && admin ? [{
      key: 'cluster',
      icon: <FolderKanban size={18} />,
      label: <span className="menu-label"><span>集群管理</span><small>服务器、节点与配置</small></span>,
    }] : []),
    ...(admin && !local ? [{
      key: 'users',
      icon: <UserCog size={18} />,
      label: <span className="menu-label"><span>用户管理</span><small>账号与角色</small></span>,
    }] : []),
  ];
  const menuItems = local ? allMenuItems.filter((item) => LOCAL_NAVS.includes(item?.key as NavKey)) : allMenuItems;
  const visible = new Set(menuItems.map((item) => item?.key as NavKey));

  if (!session) {
    return (
      <ConfigProvider theme={themeConfig}>
        <AntApp>
          <LoginPage api={api} clusterApi={clusterApi} clusterManaged={clusterManaged} onLogin={handleLogin} />
        </AntApp>
      </ConfigProvider>
    );
  }

  const writable = canWrite(session.role);
  // 没有权限的页面（例如直接打开 /users）回到可用的第一个页面。
  const shownNav: NavKey = visible.has(activeNav) ? activeNav : (menuItems[0]?.key as NavKey) ?? 'graph';

  if (!initialized && loadingSpaces) {
    return (
      <ConfigProvider theme={themeConfig}>
        <AntApp>
          <div className="boot-screen"><DatabaseZap size={30} /><Text>正在连接图数据库…</Text></div>
        </AntApp>
      </ConfigProvider>
    );
  }

  return (
    <ConfigProvider theme={themeConfig}>
      <AntApp>
        {contextHolder}{notificationContextHolder}<span className="compatibility-marker" aria-hidden="true">{COMPATIBILITY_MARKER}</span>
        <Layout className="studio-layout">
          <Sider width={248} className="studio-sider" theme="light">
            <div className="brand-block">
              <div className="brand-mark"><Layers3 size={21} strokeWidth={2.2} /></div>
              <div>
                <div className="brand-name">层岩 <span>Studio</span></div>
                <div className="brand-caption">Graph database toolbox</div>
              </div>
            </div>
            <div className="workspace-label">工作区</div>
            <Menu
              mode="inline"
              selectedKeys={[shownNav]}
              items={menuItems}
              onClick={({ key }) => {
                const next = key as NavKey;
                setActiveNav(next);
                if (next === 'graph') setGraphView('spaces');
                rememberNav(next);
              }}
              className="studio-menu"
            />
            <div className="sider-foot">
              <div className="user-card">
                <Avatar size={34} icon={<CircleUserRound size={18} />} />
                <div className="user-card-copy"><Text strong>{session.user}</Text><Text type="secondary">{local ? '管理员 · 本地登录' : `${ROLE_TEXT[session.role]?.text || session.role}角色`}</Text></div>
                <Tooltip title="修改密码"><Button type="text" icon={<KeyRound size={16} />} onClick={() => setPasswordOpen(true)} aria-label="修改密码" /></Tooltip>
                <Button type="text" icon={<LogOut size={16} />} onClick={handleLogout} aria-label={`${PERMISSION_LABEL} · 退出登录`} />
              </div>
            </div>
          </Sider>
          <Layout>
            <Header className="studio-header">
              <div className="header-title">
                  <Title level={3}>{shownNav === 'graph' ? (graphView === 'workspace' ? '图空间详情' : '图空间') : shownNav === 'running' ? '正在执行' : shownNav === 'ops' ? '集群运维' : shownNav === 'cluster' ? '集群管理' : shownNav === 'users' ? '用户管理' : '查询工作台'}</Title>
              </div>
              <div className="header-actions">
                {shownNav === 'gql' && (
                  <GraphSelector spaces={spaces} value={currentGraph} onChange={(name) => void selectGraph(name)} />
                )}
                {shownNav === 'graph' && graphView === 'workspace' && (
                  <GraphSelector spaces={spaces} value={currentGraph} onChange={(name) => void selectGraph(name, true)} />
                )}
                {shownNav === 'graph' && graphView === 'spaces' && admin && (
                  <Button type="primary" icon={<Plus size={16} />} onClick={() => setCreateGraphOpen(true)}>新建空间</Button>
                )}
                {shownNav === 'ops' && (
                  <Button icon={<RefreshCw size={15} />} loading={opsRefreshing} onClick={() => opsRefresh.current()}>刷新</Button>
                )}
              </div>
            </Header>
            <Content className="studio-content">
              {local && <Alert className="page-alert" type="warning" showIcon message="数据库不可用，当前为 root 本地登录"
                description="只能使用集群管理和运维监控。数据库恢复后请退出并重新登录，才能使用图空间、GQL 和用户管理。" />}
              {bootError && <Alert className="page-alert" type="error" showIcon message={bootError} closable onClose={() => setBootError('')} />}
              {shownNav === 'graph' && (
                graphView === 'spaces' ? (
                   <SpaceOverview api={api} spaces={spaces} currentGraph={currentGraph} canWrite={admin} onRefresh={refreshSpaces} onOpen={(name) => void selectGraph(name, true)} openCreate={createGraphOpen} onCreateChange={setCreateGraphOpen} onCopied={() => notificationApi.success({ message: '已复制', placement: 'topRight' })} />
                ) : (
                   <GraphWorkspace api={api} graph={currentGraph} aliases={spaces.find((space) => space.name === currentGraph)?.aliases || []} idType={spaces.find((space) => space.name === currentGraph)?.idType} idLength={spaces.find((space) => space.name === currentGraph)?.idLength} tab={graphTab} setTab={setGraphTab} canWrite={admin} onChanged={refreshSpaces} onIndexBuilding={setIndexBuilding} onCopied={() => notificationApi.success({ message: '已复制', placement: 'topRight' })} />
                )
              )}
              {gqlMounted && (
                <div hidden={shownNav !== 'gql'}>
                    <GqlPage api={api} graph={currentGraph} canWrite={writable} blocked={indexBuilding} active={shownNav === 'gql'} graphMaxNodes={graphMaxNodes} tableMaxNodes={tableMaxNodes} onGraphChanged={switchGraphFromEditor} onInflight={setInflightQuery} />
                </div>
              )}
              {shownNav === 'running' && <RunningQueries api={api} inflight={inflightQuery} />}
              {shownNav === 'ops' && <OpsDashboard api={api} bindRefresh={bindOpsRefresh} />}
              {shownNav === 'cluster' && <ClusterConsole api={clusterApi} />}
              {shownNav === 'users' && <UsersPage api={api} me={session.user} />}
            </Content>
          </Layout>
        </Layout>
        <ChangePasswordModal api={api} open={passwordOpen} onClose={() => setPasswordOpen(false)}
          onChanged={() => { setPasswordOpen(false); messageApi.success('密码已修改，请用新密码重新登录'); handleLogout(); }} />
      </AntApp>
    </ConfigProvider>
  );
}

const themeConfig = {
  token: {
    colorPrimary: '#5268e8',
    colorInfo: '#5268e8',
    colorSuccess: '#27a975',
    colorWarning: '#d58c29',
    colorError: '#d95468',
    borderRadius: 10,
    fontFamily: 'Inter, "PingFang SC", "Microsoft YaHei", system-ui, sans-serif',
  },
  components: {
    Layout: { headerBg: '#ffffff', siderBg: '#ffffff' },
    Menu: { itemBorderRadius: 10, itemSelectedBg: '#eef0ff', itemSelectedColor: '#5268e8' },
    Card: { borderRadiusLG: 16 },
    Table: { headerBg: '#f7f8fc' },
  },
};

function LoginPage({ api, clusterApi, clusterManaged, onLogin }: { api: CengyanApi; clusterApi: ClusterApi; clusterManaged: boolean; onLogin: (info: SessionInfo) => Promise<void> }) {
  const [form] = Form.useForm();
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [pinging, setPinging] = useState(false);
  // 托管模式首次部署：还没有 root 密码时先设置（替代原来单独的 Studio 管理员密码）。
  const [setup, setSetup] = useState<SetupStatus | null>(null);
  useEffect(() => {
    if (!clusterManaged) return;
    void clusterApi.status().then(setSetup).catch(() => setSetup(null));
  }, [clusterApi, clusterManaged]);
  const needsSetup = clusterManaged && setup !== null && !setup.initialized;

  const initialize = async (values: { password: string; legacyPassword?: string }) => {
    setLoading(true);
    setError('');
    try {
      const created = await clusterApi.setup(values.password, values.legacyPassword || '');
      const info: SessionInfo = { session: created.session, user: created.user, role: created.role, local: true };
      api.adopt(info);
      await onLogin(info);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '设置失败');
    } finally {
      setLoading(false);
    }
  };

  const login = async (values: { user: string; password: string }) => {
    setLoading(true);
    setError('');
    try {
      const info = await api.login(values.user, values.password);
      await onLogin(info);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '登录失败');
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="login-shell">
      <div className="login-orb orb-one" /><div className="login-orb orb-two" />
      <div className="login-layout">
        <div className="login-intro">
          <div className="brand-block large"><div className="brand-mark"><Layers3 size={24} /></div><div><div className="brand-name">层岩 <span>Studio</span></div><div className="brand-caption">Graph database toolbox</div></div></div>
          <Title>把图数据库变成<br /><span className="gradient-text">可操作的工作台。</span></Title>
          <Paragraph type="secondary">用清晰的空间视图管理 schema，用 GQL 直接探索数据。轻量、明亮，专注于每一次查询。</Paragraph>
          <div className="login-points"><span><Check size={15} /> 点与边类型</span><span><Check size={15} /> 索引与统计</span><span><Check size={15} /> 表格与关系图</span></div>
        </div>
        {needsSetup ? <Card className="login-card" bordered={false}>
          <div className="login-card-head"><div className="soft-icon"><KeyRound size={19} /></div><div><Title level={3}>设置 root 密码</Title><Text type="secondary">首次部署。root 是内置管理员，用来添加服务器和节点、管理用户；第一个计算节点启动时用它初始化数据库 root 账号。</Text></div></div>
          <Form layout="vertical" onFinish={(values) => void initialize(values)}>
            {setup?.legacy && <Form.Item name="legacyPassword" label="旧 Studio 管理员密码" extra="这台 Studio 由旧版本升级而来，请先输入原来的管理员密码确认身份。" rules={[{ required: true, message: '请输入旧管理员密码' }]}>
              <Input.Password size="large" prefix={<KeyRound size={17} />} autoComplete="current-password" />
            </Form.Item>}
            <Form.Item name="password" label="root 密码" rules={PASSWORD_RULES}><Input.Password size="large" prefix={<KeyRound size={17} />} autoComplete="new-password" autoFocus /></Form.Item>
            <Form.Item name="confirm" label="确认密码" dependencies={['password']} rules={[{ required: true, message: '请再次输入' },
              ({ getFieldValue }) => ({ validator: (_, value) => value === getFieldValue('password') ? Promise.resolve() : Promise.reject(new Error('两次输入不一致')) })]}>
              <Input.Password size="large" prefix={<KeyRound size={17} />} autoComplete="new-password" />
            </Form.Item>
            <Alert className={error ? 'login-status' : 'login-status is-empty'} type="error" showIcon icon={<AlertCircle size={16} />} message={error || ' '} />
            <Button type="primary" htmlType="submit" size="large" block loading={loading}>设置并进入集群管理</Button>
          </Form>
        </Card> : <Card className="login-card" bordered={false}>
          <div className="login-card-head"><div className="soft-icon"><KeyRound size={19} /></div><div><Title level={3}>登录到 Studio</Title><Text type="secondary">使用图数据库账号连接{clusterManaged ? '；数据库不可用时 root 仍可登录进入集群管理' : ''}</Text></div></div>
          <Form form={form} layout="vertical" autoComplete="off" onFinish={(values) => void login(values)}>
            <Form.Item name="user" label="用户名" rules={[{ required: true, message: '请输入用户名' }]}><Input size="large" prefix={<CircleUserRound size={17} />} autoComplete="off" /></Form.Item>
            <Form.Item name="password" label="密码" rules={[{ required: true, message: '请输入密码' }]}><Input.Password size="large" prefix={<KeyRound size={17} />} autoComplete="off" /></Form.Item>
            <Alert
              className={error ? 'login-status' : 'login-status is-empty'}
              type={error.startsWith('连接正常') ? 'success' : 'error'}
              showIcon
              icon={error.startsWith('连接正常') ? <Check size={16} /> : <AlertCircle size={16} />}
              message={error || ' '}
            />
            <Button type="primary" htmlType="submit" size="large" block loading={loading}>登录</Button>
            <Button className="login-check" type="text" block loading={pinging} onClick={async () => { setPinging(true); setError(''); try { await api.ping(); setError('连接正常，可以登录'); } catch (reason) { setError(reason instanceof Error ? reason.message : '连接失败'); } finally { setPinging(false); } }}>检查连接</Button>
          </Form>
        </Card>}
      </div>
    </div>
  );
}

function GraphSelector({ spaces, value, onChange }: { spaces: GraphSpace[]; value: string; onChange: (value: string) => void }) {
  return <Select className="header-graph-select" value={value || undefined} placeholder="选择图空间" onChange={onChange} options={spaces.map((space) => ({ value: space.name, label: <span className="select-option"><Database size={15} />{space.name}<small>{space.comment || (space.aliases.length ? space.aliases.join(', ') : '无别名')}</small></span> }))} />;
}

async function copyText(text: string): Promise<void> {
  if (navigator.clipboard?.writeText) {
    await navigator.clipboard.writeText(text);
    return;
  }
  const textarea = document.createElement('textarea');
  textarea.value = text;
  textarea.style.position = 'fixed';
  textarea.style.opacity = '0';
  document.body.appendChild(textarea);
  textarea.select();
  const copied = document.execCommand('copy');
  textarea.remove();
  if (!copied) throw new Error('无法访问剪贴板');
}

function quoteComment(comment?: string): string {
  return comment?.trim() ? ` COMMENT '${comment.trim().replaceAll("'", "''")}'` : '';
}

async function typeSchemaStatement(api: CengyanApi, type: TypeRow, node: boolean): Promise<string> {
  const response = await api.query(`DESCRIBE ${node ? 'NODE' : 'REL'} TYPE ${escapeIdent(type.name)}`);
  const properties = rowsAsObjects<TypeProperty>(response)
    .map((property) => `${escapeIdent(property.property)} ${property.type}${property.nullable ? ' NULL' : ' NOT NULL'}${quoteComment(property.comment)}`)
    .join(', ');
  const idClause = node ? ` ${graphKeySpec(type.idType, type.idLength).clause}` : '';
  return `CREATE ${node ? 'NODE' : 'REL'} TYPE ${escapeIdent(type.name)}${quoteComment(type.comment)}${idClause} (${properties})`;
}

async function graphSchemaText(api: CengyanApi): Promise<string> {
  const [nodeResponse, relResponse] = await Promise.all([api.query('SHOW NODE TYPES'), api.query('SHOW REL TYPES')]);
  const nodeTypes = rowsAsObjects<TypeRow>(nodeResponse);
  const relTypes = rowsAsObjects<TypeRow>(relResponse);
  const statements = await Promise.all([
    ...nodeTypes.map((type) => typeSchemaStatement(api, type, true)),
    ...relTypes.map((type) => typeSchemaStatement(api, type, false)),
  ]);
  return statements.join(';\n') + (statements.length ? ';' : '');
}

function SpaceOverview({ api, spaces, currentGraph, canWrite, onRefresh, onOpen, openCreate, onCreateChange, onCopied }: { api: CengyanApi; spaces: GraphSpace[]; currentGraph: string; canWrite: boolean; onRefresh: () => Promise<void>; onOpen: (name: string) => void; openCreate: boolean; onCreateChange: (open: boolean) => void; onCopied: () => void }) {
  const [graphForm] = Form.useForm();
  const [busy, setBusy] = useState(false);
  const [localError, setLocalError] = useState('');
  const idType = Form.useWatch('idType', graphForm) || 'INT64';

  const createGraph = async (values: { name: string; parts: number; replicas: number; idType: 'INT64' | 'STRING'; idLength?: number; comment?: string }) => {
    const stringId = values.idType === 'STRING';
    const idLength = Number(values.idLength);
    if (stringId && (!Number.isInteger(idLength) || idLength < 1 || idLength > 64)) {
      setLocalError('字符串主键长度必须是 1 到 64 之间的整数');
      return;
    }
    const copies = Math.trunc(values.replicas) + 1;
    const comment = values.comment?.trim() ? ` COMMENT '${values.comment.trim().replaceAll("'", "''")}'` : '';
    const idClause = stringId ? `ID STRING(${idLength})` : 'ID INT64';
    setBusy(true); setLocalError('');
    try {
      await api.query(`CREATE GRAPH ${escapeIdent(values.name.trim())} PARTS ${Math.trunc(values.parts)} REPLICAS ${copies} ${idClause}${comment}`);
      onCreateChange(false);
      graphForm.resetFields();
      await onRefresh();
    } catch (reason) { setLocalError(reason instanceof Error ? reason.message : '创建图空间失败'); }
    finally { setBusy(false); }
  };

  const dropGraph = (name: string) => Modal.confirm({ title: `删除图空间 ${name}？`, icon: <AlertCircle size={20} color="#d95468" />, content: '删除后会清掉类型、索引和数据，无法恢复。', okText: '删除图空间', okButtonProps: { danger: true }, cancelText: '取消', onOk: async () => { await api.query(`DROP GRAPH ${escapeIdent(name)}`); await onRefresh(); } });
  const exportSchema = async (name: string) => {
    try {
      await api.query(`USE ${escapeIdent(name)}`);
      await copyText(await graphSchemaText(api));
      if (currentGraph && currentGraph !== name) await api.query(`USE ${escapeIdent(currentGraph)}`);
      onCopied();
    } catch (reason) {
      setLocalError(reason instanceof Error ? reason.message : '导出图空间 Schema 失败');
    }
  };

  return <div className="page-stack space-overview">
    {localError && <Alert type="error" showIcon message={localError} closable onClose={() => setLocalError('')} />}
     <Row gutter={[18, 18]}>{spaces.map((space) => { const comment = space.comment?.trim(); return <Col xs={24} md={12} xl={8} key={space.name}><Card className="space-card" hoverable onClick={() => onOpen(space.name)}>
       <div className="space-card-top"><div className="space-icon"><Database size={19} /></div><Button type="text" icon={<ChevronRight size={18} />} onClick={(event) => { event.stopPropagation(); onOpen(space.name); }} /></div>
        <Title level={4}>{space.name}</Title><Text className="space-comment" type="secondary" title={comment || undefined}>{comment || (space.aliases.length ? `${space.aliases.length} 个别名` : '暂无别名')}</Text>
          <div className="space-card-aliases"><Space wrap>{space.aliases.map((alias) => <Tag key={alias} color="blue">{alias}</Tag>)}</Space></div>
          <div className="space-card-bottom"><div className="space-card-actions"><Button className="space-card-action-button" variant="outlined" color="primary" size="small" icon={<Copy size={14} />} onClick={(event) => { event.stopPropagation(); void exportSchema(space.name); }}>导出 Schema</Button>{canWrite && <Button className="space-card-action-button" variant="outlined" color="danger" size="small" icon={<Trash2 size={14} />} onClick={(event) => { event.stopPropagation(); dropGraph(space.name); }}>删除</Button>}</div></div>
     </Card></Col>; })}{!spaces.length && <Col span={24}><Card className="empty-card"><Empty image={<FolderKanban size={38} strokeWidth={1.3} />} description={canWrite ? '还没有图空间，先创建一个吧' : '暂时没有可访问的图空间'}>{canWrite && <Button type="primary" icon={<Plus size={16} />} onClick={() => onCreateChange(true)}>创建第一个图空间</Button>}</Empty></Card></Col>}</Row>
    <Card className="info-card" bordered={false}><div className="info-icon"><Activity size={18} /></div><div><Text strong>建议的工作流</Text><Text type="secondary">先在图模式配置 schema，再到 GQL 查询数据；查询页右上角可以随时切换空间。</Text></div></Card>
      <Modal title="新建图空间" open={openCreate} width={640} onCancel={() => onCreateChange(false)} onOk={() => graphForm.submit()} confirmLoading={busy} okText="创建" cancelText="取消">
        <Form form={graphForm} layout="vertical" initialValues={{ parts: 32, replicas: 0, idType: 'INT64', idLength: 64 }} onFinish={(values) => void createGraph(values)}>
          <Form.Item name="name" label="空间名称" rules={[{ required: true, message: '请输入空间名称' }]}><Input prefix={<Database size={16} />} placeholder="例如 Company" /></Form.Item>
          <Row gutter={12}>
            <Col span={12}><Form.Item name="parts" label="分片数量" rules={[{ required: true, message: '请输入分片数量' }, { type: 'number', min: 1, max: 4096, transform: (value) => Number(value), message: '分片数量必须在 1 到 4096 之间' }]}><InputNumber min={1} max={4096} precision={0} style={{ width: '100%' }} /></Form.Item></Col>
            <Col span={12}><Form.Item name="replicas" label="副本数量" extra="0 表示只有一份数据、没有副本，最多 5" rules={[{ required: true, message: '请输入副本数量' }, { type: 'number', min: 0, max: 5, transform: (value) => Number(value), message: '副本数量必须在 0 到 5 之间' }]}><InputNumber min={0} max={5} precision={0} style={{ width: '100%' }} /></Form.Item></Col>
          </Row>
          <Row gutter={12}>
            <Col span={12}><Form.Item name="idType" label="主键类型" rules={[{ required: true, message: '请选择主键类型' }]}><Select options={GRAPH_ID_TYPES} onChange={(value: 'INT64' | 'STRING') => graphForm.setFieldValue('idLength', 64)} /></Form.Item></Col>
            <Col span={12}>{idType === 'STRING'
              ? <Form.Item name="idLength" label="主键长度" extra="字符串主键的最大长度，范围 1 到 64" rules={[{ validator: (_, value) => !Number.isInteger(Number(value)) || Number(value) < 1 || Number(value) > 64 ? Promise.reject(new Error('请输入 1 到 64 的整数')) : Promise.resolve() }]}><InputNumber min={1} max={64} precision={0} style={{ width: '100%' }} /></Form.Item>
              : <Form.Item label="主键长度"><Input disabled value="固定 INT64（64 位）" /></Form.Item>}</Col>
          </Row>
          <Form.Item name="comment" label="空间注释"><Input.TextArea rows={3} placeholder="说明这个图空间的业务用途" /></Form.Item>
        </Form>
      </Modal>
  </div>;
}

function GraphWorkspace({ api, graph, aliases, idType, idLength, tab, setTab, canWrite, onChanged, onIndexBuilding, onCopied }: { api: CengyanApi; graph: string; aliases: string[]; idType?: string; idLength?: number; tab: GraphTab; setTab: (tab: GraphTab) => void; canWrite: boolean; onChanged: () => Promise<void>; onIndexBuilding: (building: boolean) => void; onCopied: () => void }) {
  const items: TabsProps['items'] = [
    { key: 'nodes', label: <span className="tab-label"><Boxes size={16} />点类型</span>, children: <TypesPanel api={api} graph={graph} node canWrite={canWrite} onCopied={onCopied} idType={idType} idLength={idLength} /> },
    { key: 'rels', label: <span className="tab-label"><GitBranch size={16} />边类型</span>, children: <TypesPanel api={api} graph={graph} node={false} canWrite={canWrite} onCopied={onCopied} idType={idType} idLength={idLength} /> },
    { key: 'indexes', label: <span className="tab-label"><Search size={16} />索引</span>, children: <IndexesPanel key={graph} api={api} canWrite={canWrite} onBuildingChange={onIndexBuilding} /> },
    { key: 'stats', label: <span className="tab-label"><Gauge size={16} />统计信息</span>, children: <StatsPanel api={api} graph={graph} /> },
    { key: 'aliases', label: <span className="tab-label"><Copy size={16} />别名管理</span>, children: <AliasPanel api={api} graph={graph} aliases={aliases} canWrite={canWrite} onChanged={onChanged} /> },
    { key: 'replicas', label: <span className="tab-label"><Server size={16} />副本管理</span>, children: <ReplicaPanel api={api} graph={graph} canWrite={canWrite} active={tab === 'replicas'} /> },
  ];
  return <div className="page-stack workspace-page"><div className="workspace-banner"><div className="workspace-identity"><Title level={3}>{graph}</Title></div><Tag color="green" icon={<Check size={13} />}>已连接</Tag></div><Card className="workspace-card" bordered={false}><Tabs activeKey={tab} onChange={(key) => setTab(key as GraphTab)} items={items} /></Card></div>;
}

function AliasPanel({ api, graph, aliases, canWrite, onChanged }: { api: CengyanApi; graph: string; aliases: string[]; canWrite: boolean; onChanged: () => Promise<void> }) {
  const [open, setOpen] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [form] = Form.useForm();
  const create = async (values: { alias: string }) => {
    setBusy(true); setError('');
    try {
      await api.query(["CREATE", "ALIAS"].join(' ') + ` ${escapeIdent(values.alias.trim())} FOR GRAPH ${escapeIdent(graph)}`);
      setOpen(false);
      form.resetFields();
      await onChanged();
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '创建别名失败');
    } finally {
      setBusy(false);
    }
  };
  const drop = (alias: string) => Modal.confirm({
    title: `删除别名 ${alias}？`,
    content: '别名删除不会影响这个图空间。',
    okText: '删除别名',
    okButtonProps: { danger: true },
    cancelText: '取消',
    onOk: async () => {
      try { await api.query(`DROP ALIAS ${escapeIdent(alias)}`); await onChanged(); }
      catch (reason) { setError(reason instanceof Error ? reason.message : '删除别名失败'); throw reason; }
    },
  });
  return <div className="panel-stack">
    <div className="panel-toolbar"><div><Title level={4}>别名管理</Title><Text type="secondary">给 {graph} 增加可以代替空间名使用的别名。</Text></div>{canWrite && <Button type="primary" icon={<Plus size={15} />} onClick={() => setOpen(true)}>新建别名</Button>}</div>
    {error && <Alert type="error" showIcon message={error} closable onClose={() => setError('')} />}
    {aliases.length ? <Table rowKey="alias" pagination={false} dataSource={aliases.map((alias) => ({ alias }))} columns={[{ title: '别名', dataIndex: 'alias', render: (value: string) => <span className="code-pill">{value}</span> }, { title: '指向', render: () => graph }, { title: '操作', width: 100, render: (_: unknown, row: { alias: string }) => canWrite && <Button type="link" danger size="small" onClick={() => drop(row.alias)}>删除</Button> }]} /> : <Empty description="这个空间还没有别名" />}
    <Modal title="创建别名" open={open} confirmLoading={busy} onCancel={() => setOpen(false)} onOk={() => form.submit()} okText="创建别名" cancelText="取消"><Form form={form} layout="vertical" onFinish={(values) => void create(values)}><Form.Item name="alias" label="别名" rules={[{ required: true, message: '请输入别名' }]}><Input placeholder="例如 corp" /></Form.Item></Form></Modal>
  </div>;
}

function TypesPanel({ api, graph, node, canWrite, onCopied, idType, idLength }: { api: CengyanApi; graph: string; node: boolean; canWrite: boolean; onCopied: () => void; idType?: string; idLength?: number }) {
  const [rows, setRows] = useState<TypeRow[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [createOpen, setCreateOpen] = useState(false);
  const [detail, setDetail] = useState<{ name: string; rows: TypeProperty[] } | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [createForm] = Form.useForm();
  const kind = node ? 'NODE' : 'REL';
  const title = node ? '点类型' : '边类型';

  const load = useCallback(async () => {
    setLoading(true); setError('');
    try { const response = await api.query(`SHOW ${node ? 'NODE' : 'REL'} TYPES`); setRows(rowsAsObjects<TypeRow>(response)); }
    catch (reason) { setError(reason instanceof Error ? reason.message : `加载${title}失败`); }
    finally { setLoading(false); }
  }, [api, node, title]);
  useEffect(() => { void load(); }, [load, graph]);
  const keySpec = graphKeySpec(idType, idLength);

  const create = async (values: {
    name: string;
    comment?: string;
    properties?: Array<{ name?: string; type?: string; nullable?: boolean; comment?: string }>;
  }) => {
    const props = (values.properties || []).filter((item) => item.name?.trim()).map((item) => `${escapeIdent(item.name!.trim())} ${item.type || 'STRING'}${item.nullable === false ? ' NOT NULL' : ' NULL'}${item.comment ? ` COMMENT '${item.comment.replaceAll("'", "''")}'` : ''}`);
    const idClause = node ? ` ${keySpec.clause}` : '';
    const comment = values.comment ? ` COMMENT '${values.comment.replaceAll("'", "''")}'` : '';
    try { await api.query(`CREATE ${kind} TYPE ${escapeIdent(values.name.trim())}${comment}${idClause} (${props.join(', ')})`); setCreateOpen(false); createForm.resetFields(); await load(); }
    catch (reason) { setError(reason instanceof Error ? reason.message : `创建${title}失败`); }
  };
  const describe = async (name: string) => {
    setDetail({ name, rows: [] });
    setDetailLoading(true);
    try {
      const response = await api.query(`DESCRIBE ${kind} TYPE ${escapeIdent(name)}`);
      setDetail({ name, rows: rowsAsObjects<TypeProperty>(response) });
    } catch (reason) {
      setDetail(null);
      setError(reason instanceof Error ? reason.message : '读取列失败');
    } finally {
      setDetailLoading(false);
    }
  };
  const exportType = async (type: TypeRow) => {
    try { await copyText(await typeSchemaStatement(api, type, node)); onCopied(); }
    catch (reason) { setError(reason instanceof Error ? reason.message : '导出结构失败'); }
  };

  const columns: TableProps<TypeRow>['columns'] = [
    { title: '名称', dataIndex: 'name', width: 200, fixed: 'left', ellipsis: true, render: (value: string, row: TypeRow) => <Tooltip title={row.comment || value}><span className="code-pill">{value}</span></Tooltip> },
    ...(node ? [
      { title: 'ID 类型', dataIndex: 'idType', width: 120, render: (value: string) => value || 'INT' },
      { title: 'ID 长度', dataIndex: 'idLength', width: 120, render: (value: number, record: TypeRow) => (String(record.idType || 'INT').toUpperCase() === 'STRING' ? value || '-' : '64 位') },
      { title: '描述', dataIndex: 'comment', width: 240, ellipsis: true, render: (value: string) => value || '—' },
    ] : [
      { title: '边描述', dataIndex: 'comment', width: 240, ellipsis: true, render: (value: string) => value || '—' },
    ]),
    { title: '编号', dataIndex: 'id', width: 100 },
    { title: '版本', dataIndex: 'schemaVersion', width: 100 },
    { title: '操作', key: 'actions', width: 200, render: (_, record) => <span className="table-actions"><Button type="link" size="small" onClick={() => void describe(record.name)}>查看列</Button><Button type="link" size="small" onClick={() => void exportType(record)}>导出结构</Button></span> },
  ];
  const tableScrollX = columns.reduce((total, column) => total + Number(column.width ?? 0), 0);
  return <div className="panel-stack"><div className="panel-toolbar"><div><Title level={4}>{title}</Title></div><Space>{canWrite && <Button icon={<Plus size={15} />} onClick={() => setCreateOpen(true)}>新建{title}</Button>}<Button type="text" icon={<RefreshCw size={15} />} onClick={() => void load()} loading={loading}>刷新</Button></Space></div>{error && <Alert type="error" showIcon message={error} closable onClose={() => setError('')} />}<Modal title={detail ? `${detail.name} 的列` : '列详情'} open={detail !== null} width={760} destroyOnHidden onCancel={() => setDetail(null)} footer={<Button onClick={() => setDetail(null)}>关闭</Button>}><Table size="small" pagination={false} rowKey="property" loading={detailLoading} scroll={{ y: 420 }} locale={{ emptyText: detailLoading ? '正在读取列' : '这个类型还没有列' }} columns={[{ title: '属性', dataIndex: 'property', render: (value: string) => <span className="code-pill">{value}</span> }, { title: '类型', dataIndex: 'type', width: 120 }, { title: '可空', dataIndex: 'nullable', width: 90, render: (value: boolean) => value ? <Tag color="blue">NULL</Tag> : <Tag>必填</Tag> }, { title: '注释', dataIndex: 'comment', ellipsis: true, render: (value: string) => value || '—' }]} dataSource={detail?.rows ?? []} /></Modal>{rows.length ? <Table rowKey="name" loading={loading} columns={columns} dataSource={rows} scroll={{ x: tableScrollX }} pagination={{ pageSize: 8, hideOnSinglePage: true }} /> : <Empty description={`还没有${title}`} />}
    <Modal title={`新建${title}`} open={createOpen} onCancel={() => setCreateOpen(false)} onOk={() => createForm.submit()} okText="创建" cancelText="取消"><Form form={createForm} layout="vertical" initialValues={{ properties: [{ type: 'STRING', nullable: true }] }} onFinish={(values) => void create(values)}><Form.Item name="name" label="类型名称" rules={[{ required: true, message: '请输入类型名称' }]}><Input placeholder={node ? '例如 Person' : '例如 knows'} /></Form.Item><Alert type="info" showIcon message={`主键使用图空间的 ${keySpec.label}`} description="点类型和边类型都使用建图时选定的主键，不能在这里修改。" /><Form.List name="properties">{(fields, { add, remove }) => <div className="property-list">{fields.map((field) => <div className="property-row" key={field.key}><Form.Item {...field} name={[field.name, 'name']}><Input placeholder="属性名" /></Form.Item><Form.Item {...field} name={[field.name, 'type']}><Select options={TYPES.map((type) => ({ value: type, label: type }))} /></Form.Item><Form.Item {...field} name={[field.name, 'nullable']} valuePropName="checked"><label className="checkbox-field"><input type="checkbox" />可空</label></Form.Item><Form.Item {...field} name={[field.name, 'comment']}><Input placeholder="字段注释" /></Form.Item><Button type="text" icon={<Trash2 size={15} />} onClick={() => remove(field.name)} /></div>)}<Button type="dashed" block icon={<Plus size={15} />} onClick={() => add({ type: 'STRING', nullable: true })}>添加属性</Button></div>}</Form.List></Form></Modal>
  </div>;
}

function IndexesPanel({ api, canWrite, onBuildingChange }: { api: CengyanApi; canWrite: boolean; onBuildingChange: (building: boolean) => void }) {
  const [rows, setRows] = useState<IndexRow[]>([]);
  const [nodeTypes, setNodeTypes] = useState<string[]>([]);
  const [relTypes, setRelTypes] = useState<string[]>([]);
  const [properties, setProperties] = useState<TypeProperty[]>([]);
  const [loading, setLoading] = useState(false);
  const [createOpen, setCreateOpen] = useState(false);
  const [creating, setCreating] = useState(false);
  const [rebuilding, setRebuilding] = useState('');
  const [error, setError] = useState('');
  const [createError, setCreateError] = useState('');
  const [form] = Form.useForm();
  const target = Form.useWatch('target', form) || 'NODE';
  const type = Form.useWatch('type', form);
  const building = rows.some((row) => row.building);
  const loadSequence = useRef(0);
  useEffect(() => { onBuildingChange(building || !!rebuilding); }, [building, rebuilding, onBuildingChange]);

  const load = useCallback(async (quiet = false) => {
    const sequence = ++loadSequence.current;
    if (!quiet) setLoading(true);
    try {
      const indexes = rowsAsObjects<IndexRow>(await api.query('SHOW INDEXES'));
      if (sequence === loadSequence.current) {
        setRows(indexes);
        setError('');
      }
      return indexes;
    } catch (reason) {
      if (sequence === loadSequence.current) setError(reason instanceof Error ? reason.message : '加载索引失败');
    } finally {
      if (sequence === loadSequence.current) setLoading(false);
    }
  }, [api]);
  const loadTypes = useCallback(async () => {
    try {
      const [nodes, rels] = await Promise.all([api.query('SHOW NODE TYPES'), api.query('SHOW REL TYPES')]);
      setNodeTypes(rowsAsObjects<TypeRow>(nodes).map((row) => row.name));
      setRelTypes(rowsAsObjects<TypeRow>(rels).map((row) => row.name));
    } catch (reason) {
      setCreateError(reason instanceof Error ? reason.message : '加载索引类型失败');
    }
  }, [api]);
  useEffect(() => {
    void load();
    return () => { loadSequence.current++; };
  }, [load]);
  useEffect(() => {
    if (!building && !creating && !rebuilding) return;
    let stopped = false;
    let timer: number;
    const poll = async () => {
      await load(true);
      if (!stopped) timer = window.setTimeout(poll, 2000);
    };
    timer = window.setTimeout(poll, 2000);
    return () => { stopped = true; window.clearTimeout(timer); };
  }, [building, creating, rebuilding, load]);
  useEffect(() => { form.setFieldValue('type', (target === 'NODE' ? nodeTypes : relTypes)[0]); }, [target, nodeTypes, relTypes, form]);
  useEffect(() => {
    setProperties([]);
    if (!createOpen || !type) return;
    let stopped = false;
    void api.query(`DESCRIBE ${target === 'NODE' ? 'NODE' : 'REL'} TYPE ${escapeIdent(type)}`).then((response) => {
      if (!stopped) setProperties(rowsAsObjects<TypeProperty>(response));
    }).catch((reason) => {
      if (!stopped) setCreateError(reason instanceof Error ? reason.message : '加载索引属性失败');
    });
    return () => { stopped = true; };
  }, [api, createOpen, target, type]);
  const openCreate = () => {
    setCreateError('');
    setCreateOpen(true);
    void loadTypes();
  };
  const create = async (values: { name: string; target: 'NODE' | 'REL'; type: string; properties: string[]; unique?: boolean }) => {
    if (creating) return;
    const name = values.name.trim();
    setCreating(true);
    setCreateError('');
    try {
      const unique = values.unique ? 'UNIQUE ' : '';
      await api.query(`CREATE ${unique}INDEX ${escapeIdent(name)} ON ${values.target} TYPE ${escapeIdent(values.type)} (${values.properties.map(escapeIdent).join(', ')})`, 30000);
      setCreateOpen(false);
      form.resetFields();
      await load();
    } catch (reason) {
      const message = reason instanceof Error ? reason.message : '创建索引失败';
      const uncertain = /^(UNAVAILABLE|QUERY_TIMEOUT)\b/.test(message) || message.includes('提交状态无法确认');
      const indexes = await load();
      if (uncertain && indexes?.some((row) => row.name === name)) {
        setCreateOpen(false);
        form.resetFields();
      } else {
        setCreateError(message);
      }
    } finally {
      setCreating(false);
    }
  };
  const rebuild = async (name: string) => {
    if (rebuilding || building) return;
    setRebuilding(name);
    setError('');
    try { await api.admin('rebuildIndex', name, 120000); message.success(`索引 ${name} 已重建`); await load(); }
    catch (reason) { setError(reason instanceof Error ? reason.message : '重建索引失败'); }
    finally { setRebuilding(''); }
  };
  const drop = (name: string) => Modal.confirm({ title: `删除索引 ${name}？`, content: '删除后查询将不再使用它。', okText: '删除', okButtonProps: { danger: true }, cancelText: '取消', onOk: async () => { await api.query(`DROP INDEX ${escapeIdent(name)}`); await load(); } });
  const columns: TableProps<IndexRow>['columns'] = [{ title: '名称', dataIndex: 'name', width: 160, ellipsis: true, render: (value: string) => <span className="code-pill">{value}</span> }, { title: '目标', dataIndex: 'target', width: 90, render: (value: string) => <Tag>{value}</Tag> }, { title: '类型', dataIndex: 'type', width: 140, ellipsis: true }, { title: '属性', dataIndex: 'properties', width: 220, ellipsis: true, render: (value: string) => <span className="cell-ellipsis" title={value}>{value}</span> }, { title: '约束', dataIndex: 'unique', width: 100, render: (value: boolean) => value ? <Tag color="purple">UNIQUE</Tag> : <Text type="secondary">普通</Text> }, { title: '状态', dataIndex: 'ready', width: 100, render: (value: boolean, row) => row.building ? <Tag color="processing">构建中</Tag> : value ? <Tag color="green">READY</Tag> : <Tag color="orange">待重建</Tag> }, { title: '操作', key: 'actions', width: 120, fixed: 'right', render: (_, row) => canWrite && <span className="table-actions"><Button type="link" size="small" disabled={building || creating || !!rebuilding || row.ready} loading={rebuilding === row.name} onClick={() => void rebuild(row.name)}>重建</Button><Button type="link" danger size="small" disabled={building || creating || !!rebuilding} onClick={() => drop(row.name)}>删除</Button></span> }];
  return <div className="panel-stack"><div className="panel-toolbar"><div><Title level={4}>索引</Title><Text type="secondary">创建后需点击“重建”，索引才会进入 READY 状态。重建期间禁止提交新的请求。</Text></div><Space>{canWrite && <Button type="primary" icon={<Plus size={15} />} disabled={building || creating || !!rebuilding} onClick={openCreate}>新建索引</Button>}<Button type="text" icon={<RefreshCw size={15} />} onClick={() => void load()} loading={loading}>刷新</Button></Space></div>{error && <Alert type="error" showIcon message={error} closable onClose={() => setError('')} />}{rows.length ? <Table rowKey="name" loading={loading} columns={columns} dataSource={rows} scroll={{ x: 930 }} pagination={{ pageSize: 8, hideOnSinglePage: true }} /> : <Empty description={loading ? "正在加载索引" : error ? "暂时无法读取索引" : creating ? "正在提交索引" : "还没有索引"} />}
    <Modal title="新建索引" open={createOpen} confirmLoading={creating} onCancel={() => setCreateOpen(false)} onOk={() => form.submit()} okText="创建" cancelText="取消"><Form form={form} layout="vertical" disabled={creating} initialValues={{ target: 'NODE', unique: false }} onFinish={(values) => void create(values)}>{createError && <Alert type="error" showIcon message={createError} />}<Form.Item name="name" label="索引名称" rules={[{ required: true, message: '请输入索引名称' }]}><Input placeholder="例如 by_name" /></Form.Item><Row gutter={12}><Col span={10}><Form.Item name="target" label="目标"><Select options={[{ value: 'NODE', label: '点类型' }, { value: 'REL', label: '边类型' }]} /></Form.Item></Col><Col span={14}><Form.Item name="type" label="类型" rules={[{ required: true, message: '请选择类型' }]}><Select options={(target === 'NODE' ? nodeTypes : relTypes).map((name) => ({ value: name, label: name }))} /></Form.Item></Col></Row><Form.Item name="properties" label="索引属性" rules={[{ required: true, message: '至少选择一个属性' }]}><Select mode="multiple" options={properties.map((property) => ({ value: property.property, label: `${property.property} · ${property.type}` }))} placeholder="选择属性" /></Form.Item><Form.Item name="unique" valuePropName="checked"><label className="checkbox-field"><input type="checkbox" />唯一索引</label></Form.Item><Alert type="info" showIcon message="创建后请在索引列表中点击“重建”。" /></Form></Modal>
  </div>;
}

function StatsPanel({ api, graph }: { api: CengyanApi; graph: string }) {
  const [rows, setRows] = useState<StatsRow[]>([]);
  const [countedAt, setCountedAt] = useState<number | null>(null);
  const [storageBytes, setStorageBytes] = useState<number | null>(null);
  const [storageDetail, setStorageDetail] = useState<{ indexBytes: number; replicas: number; expectedReplicas: number } | null>(null);
  const [storageAt, setStorageAt] = useState<number | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [storageLoading, setStorageLoading] = useState(false);
  const requestSequence = useRef(0);
  const load = useCallback(async (refresh: boolean) => {
    const sequence = ++requestSequence.current;
    setLoading(true);
    setError('');
    try {
      const stats = await api.admin('stats', '', undefined, refresh);
      if (sequence !== requestSequence.current) return;
      setRows(rowsAsObjects<StatsRow>(stats));
      setCountedAt(typeof stats.collectedAt === 'number' ? stats.collectedAt : null);
      // 数量来自分片计数元数据，先展示；文件大小查询较慢时不再阻塞节点/边数量。
      setStorageLoading(true);
      void api.admin('storage').then((storageResult) => {
        if (sequence !== requestSequence.current) return;
        const [bytes, indexBytes, replicas, expectedReplicas] = (storageResult?.rows?.[0] ?? []).map(Number);
        setStorageBytes(Number.isFinite(bytes) && bytes >= 0 ? bytes : null);
        setStorageDetail(Number.isFinite(indexBytes) && Number.isFinite(replicas) && Number.isFinite(expectedReplicas)
          ? { indexBytes, replicas, expectedReplicas } : null);
        setStorageAt(typeof storageResult?.collectedAt === 'number' ? storageResult.collectedAt : null);
      }).catch(() => {
        if (sequence === requestSequence.current) { setStorageBytes(null); setStorageDetail(null); }
      }).finally(() => {
        if (sequence === requestSequence.current) setStorageLoading(false);
      });
    } catch (reason) {
      if (sequence !== requestSequence.current) return;
      setError(reason instanceof Error ? reason.message : '加载统计信息失败');
    } finally {
      if (sequence === requestSequence.current) setLoading(false);
    }
  }, [api]);
  useEffect(() => {
    setRows([]);
    setCountedAt(null);
    setStorageBytes(null);
    setStorageDetail(null);
    setStorageLoading(false);
    void load(false);
    return () => { requestSequence.current++; };
  }, [load, graph]);
  const nodeCount = rows.filter((row) => row.target === 'NODE').reduce((sum, row) => sum + Number(row.count), 0);
  const edgeCount = rows.filter((row) => row.target === 'REL').reduce((sum, row) => sum + Number(row.count), 0);
  const countValue = countedAt == null ? '—' : undefined;
  return <div className="panel-stack">
    <div className="panel-toolbar">
      <div>
        <Title level={4}>统计信息</Title>
        <Text type="secondary">{graph} 按类型统计，直接汇总分片持久化计数，不扫描图数据。并发事务收尾期间计数可能短暂滞后。</Text>
        <div className="stats-cache-time"><Text type="secondary">计数读取时间：{loading && countedAt == null ? '读取中' : countedAt == null ? '尚未读取' : formatCollectedAt(countedAt)}</Text></div>
      </div>
      <Button type="text" icon={<RefreshCw size={15} />} onClick={() => void load(true)} loading={loading}>刷新</Button>
    </div>
    {error && <Alert type="error" showIcon message={error} closable onClose={() => setError('')} />}
    <Row gutter={[16, 16]}>
      <Col xs={24} md={12}><Card className="metric-card"><Statistic title="节点数量" value={countValue ?? nodeCount} prefix={<Boxes size={18} />} /></Card></Col>
      <Col xs={24} md={12}><Card className="metric-card"><Statistic title="边数量" value={countValue ?? edgeCount} prefix={<GitBranch size={18} />} /></Card></Col>
    </Row>
    <Card className="storage-card">
      <div className="storage-icon"><Database size={19} /></div>
      <div>
        <Text strong>存储占用</Text>
        <Text type="secondary">本图节点和边数据已落盘大小，含全部副本；不含 Raft 日志、快照、索引和其他图。</Text>
        {!storageLoading && storageDetail && <Text type="secondary">
          {storageDetail.replicas} 个分片副本{storageDetail.replicas < storageDetail.expectedReplicas ? `（${storageDetail.expectedReplicas - storageDetail.replicas} 个未上报，结果偏小）` : ''}，索引另占 {formatBytes(storageDetail.indexBytes)}
        </Text>}
        {storageAt != null && <Text type="secondary">读取时间：{formatCollectedAt(storageAt)}</Text>}
      </div>
      <Tag color="blue">{storageLoading ? '读取中' : storageBytes == null ? '未能读取' : formatBytes(storageBytes)}</Tag>
    </Card>
    {rows.length ? <Table rowKey={(row) => `${row.target}-${row.name}`} loading={loading} columns={[{ title: '对象', dataIndex: 'target', render: (value: string) => <Tag>{value}</Tag> }, { title: '类型', dataIndex: 'name' }, { title: '数量', dataIndex: 'count' }]} dataSource={rows} pagination={false} /> : <Empty description={loading ? '读取计数中…' : countedAt == null ? '尚未读取计数，请重试' : '暂无类型统计'} />}
  </div>;
}

function freshnessText(kind: string, collectedAt: number): string {
  return `${kind}统计于 ${formatCollectedAt(collectedAt)}，30 分钟内不重新扫描。`;
}

function formatCollectedAt(millis: number): string {
  const date = new Date(millis);
  const pad = (value: number) => String(value).padStart(2, '0');
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  const units = ['KB', 'MB', 'GB', 'TB'];
  let value = bytes;
  for (const unit of units) {
    value /= 1024;
    if (value < 1024 || unit === units[units.length - 1]) return `${value.toFixed(value < 10 ? 2 : 1)} ${unit}`;
  }
  return `${bytes} B`;
}

type RunningRow = { queryId: string; user: string; elapsedMs: number; query: string; local?: boolean };

function withInflight(rows: RunningRow[], inflight: string): RunningRow[] {
  const text = inflight.trim();
  if (!text || rows.some((row) => row.query.trim() === text)) return rows;
  return [{ queryId: 'local', user: '', elapsedMs: 0, query: text, local: true }, ...rows];
}

function formatElapsed(ms: number) {
  const safe = Number.isFinite(ms) ? Math.max(0, ms) : 0;
  return `${Math.round(safe)} ms`;
}

function sleep(ms: number) {
  return new Promise((resolve) => {
    window.setTimeout(resolve, ms);
  });
}

function RunningQueries({ api, inflight }: { api: CengyanApi; inflight: string }) {
  const { message: messageApi, modal } = AntApp.useApp();
  const [rows, setRows] = useState<RunningRow[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [stoppingIds, setStoppingIds] = useState<ReadonlySet<string>>(() => new Set());
  const stoppingRef = useRef(new Set<string>());
  const alive = useRef(true);

  const rememberStopping = (queryId: string, active: boolean) => {
    const next = new Set(stoppingRef.current);
    if (active) next.add(queryId);
    else next.delete(queryId);
    stoppingRef.current = next;
    setStoppingIds(next);
  };

  const load = useCallback(async (quiet: boolean): Promise<RunningRow[] | null> => {
    if (!quiet) setLoading(true);
    try {
      const response = await api.queries();
      if (!alive.current) return null;
      const next = rowsAsObjects<RunningRow>(response).map((row) => ({
        queryId: String(row.queryId ?? ''),
        user: String(row.user ?? ''),
        elapsedMs: Number(row.elapsedMs ?? 0),
        query: String(row.query ?? ''),
      }));
      setRows(next);
      setError('');
      return next;
    } catch (reason) {
      if (!alive.current) return null;
      setError(reason instanceof Error ? reason.message : '读取正在执行的查询失败');
      return null;
    } finally {
      if (alive.current && !quiet) setLoading(false);
    }
  }, [api]);

  useEffect(() => {
    alive.current = true;
    void load(false);
    const timer = window.setInterval(() => { void load(true); }, 2000);
    return () => {
      alive.current = false;
      window.clearInterval(timer);
    };
  }, [load]);

  const beginKill = (queryId: string) => {
    if (stoppingRef.current.has(queryId)) return;
    rememberStopping(queryId, true);
    void (async () => {
      try {
        await api.cancelQuery(queryId);
      } catch (reason) {
        if (!alive.current) return;
        const listed = await load(true);
        if (!alive.current) return;
        rememberStopping(queryId, false);
        if (listed && !listed.some((item) => item.queryId === queryId)) {
          messageApi.success('已终止');
          return;
        }
        messageApi.error(reason instanceof Error ? reason.message : '终止失败');
        return;
      }
      while (alive.current && stoppingRef.current.has(queryId)) {
        await sleep(1000);
        if (!alive.current || !stoppingRef.current.has(queryId)) return;
        const listed = await load(true);
        if (!alive.current || !stoppingRef.current.has(queryId)) return;
        if (listed && !listed.some((item) => item.queryId === queryId)) {
          rememberStopping(queryId, false);
          messageApi.success('已终止');
          return;
        }
      }
    })();
  };

  const kill = (row: RunningRow) => {
    if (stoppingRef.current.has(row.queryId)) return;
    modal.confirm({
      title: '终止这条查询',
      content: `${row.user || '该用户'} 正在执行的语句会被取消。`,
      okText: '终止',
      okButtonProps: { danger: true },
      cancelText: '取消',
      onOk: () => {
        beginKill(row.queryId);
      },
    });
  };

  return (
    <div className="panel-stack">
      <div className="panel-toolbar">
        <div>
          <Title level={4}>正在执行的查询</Title>
          <Text type="secondary">读写用户可以查看并终止当前还没结束的 GQL。</Text>
        </div>
        <Button type="text" icon={<RefreshCw size={15} />} onClick={() => void load(false)} loading={loading}>刷新</Button>
      </div>
      {error && <Alert type="error" showIcon message={error} closable onClose={() => setError('')} />}
      <Card>
        <Table<RunningRow>
          rowKey="queryId"
          loading={loading && rows.length === 0}
          dataSource={withInflight(rows, inflight)}
          pagination={false}
          locale={{ emptyText: '当前没有正在执行的查询' }}
          columns={[
            { title: '提交用户', dataIndex: 'user', width: 160 },
            { title: '执行时间', dataIndex: 'elapsedMs', width: 140, render: (ms: number, row: RunningRow) => row.local ? '本页提交' : formatElapsed(ms) },
            { title: 'GQL', dataIndex: 'query', render: (query: string) => <pre className="running-gql">{query}</pre> },
            {
              title: '操作',
              width: 168,
              render: (_value: unknown, row: RunningRow) => {
                const stopping = stoppingIds.has(row.queryId);
                return (
                  <Button
                    danger
                    size="small"
                    className={stopping ? 'kill-stopping' : undefined}
                    disabled={stopping || row.local}
                    aria-busy={stopping}
                    icon={stopping ? <RefreshCw size={13} className="kill-spin" /> : undefined}
                    onClick={() => kill(row)}
                  >
                    {row.local ? '执行中' : stopping ? '执行终止中' : '终止'}
                  </Button>
                );
              },
            },
          ]}
        />
      </Card>
    </div>
  );
}

type ScriptResult = { statement: string; response: QueryResponse; elapsedMs: number };
type QueryWarning = { id: number; message: string; showInResults: boolean };

function GqlPage({ api, graph, canWrite, blocked, active, graphMaxNodes, tableMaxNodes, onGraphChanged, onInflight }: { api: CengyanApi; graph: string; canWrite: boolean; blocked: boolean; active: boolean; graphMaxNodes: number; tableMaxNodes: number; onGraphChanged: (name: string) => void; onInflight: (query: string) => void }) {
  const { notification: notificationApi } = AntApp.useApp();
  const [query, setQuery] = useState(() => {
    const saved = localStorage.getItem('cengyan.studio.last-query') || DEFAULT_QUERY;
    return saved === LEGACY_SAMPLE_QUERY ? DEFAULT_QUERY : saved;
  });
  const [result, setResult] = useState<ScriptResult[] | null>(null);
  const [warnings, setWarnings] = useState<QueryWarning[]>([]);
  const [running, setRunning] = useState(false);
  const [progress, setProgress] = useState('');
  const [editorReady, setEditorReady] = useState(false);
  const [exporting, setExporting] = useState(false);
  const editorRef = useRef<Parameters<OnMount>[0] | null>(null);
  const runQueryRef = useRef<() => void>(() => {});
  const exportingRef = useRef(false);
  const nextWarningId = useRef(0);
  const visibleWarning = warnings[0];
  const reportQueryError = (message: string, showInResults = false) => {
    const warning = { id: ++nextWarningId.current, message, showInResults };
    setWarnings((pending) => [...pending, warning]);
  };
  useEffect(() => {
    if (!visibleWarning) return;
    const key = `gql-warning-${visibleWarning.id}`;
    let current = true;
    notificationApi.error({
      key,
      title: '查询失败',
      description: visibleWarning.message,
      placement: 'topRight',
      duration: 10,
      pauseOnHover: false,
      closable: true,
      onClose: () => {
        if (current) setWarnings((pending) => pending[0] === visibleWarning ? pending.slice(1) : pending);
      },
    });
    return () => {
      current = false;
      notificationApi.destroy(key);
    };
  }, [notificationApi, visibleWarning]);
  const runQuery = async () => {
    if (blocked) return;
    if (exportingRef.current || exporting) return;
    const text = editorRef.current?.getValue() ?? query;
    if (!graph) { reportQueryError('请先在右上角选择图空间'); return; }
    const statements = [text.trim()];
    if (!statements[0]) { reportQueryError('GQL 语句不能为空'); return; }
    setRunning(true);
    onInflight(text.trim());
    const done: ScriptResult[] = [];
    try {
      setProgress(text.includes(';') ? '正在执行脚本，返回最后一条语句的结果' : '');
       const response = await api.query(text, 30000);
       done.push({ statement: text.trim(), response, elapsedMs: Number(response.elapsedMs ?? 0) });
       setResult([...done]);
      // 只认单独成句的 USE g / SESSION SET GRAPH g；USE g MATCH ... 只对那一条生效，不切换当前图。
      const uses = [...text.matchAll(/(?:^|;)\s*(?:USE|SESSION\s+SET\s+(?:PROPERTY\s+)?GRAPH)\s+([\p{L}_][\p{L}\p{N}_]*)\s*(?=;|$)/giu)];
      if (uses.length) onGraphChanged(uses[uses.length - 1][1]);
      localStorage.setItem('cengyan.studio.last-query', text);
    } catch (reason) {
      const message = reason instanceof Error ? reason.message : '查询失败';
      setResult(null);
      reportQueryError(message, true);
    } finally {
      setRunning(false);
      setProgress('');
      onInflight('');
    }
  };
  const exportCsv = async () => {
    if (exportingRef.current || running) return;
    const text = editorRef.current?.getValue() ?? query;
    if (!graph) { reportQueryError('请先在右上角选择图空间'); return; }
    if (!text.trim()) { reportQueryError('GQL 语句不能为空'); return; }
    exportingRef.current = true;
    setExporting(true);
    setProgress('正在重新执行查询并生成 CSV…');
    try {
      const response = await api.query(text, 30000);
      const columns = response.columns || [];
      if (!columns.length) {
        throw new Error('当前查询没有可导出的表格结果');
      }
      const csv = [columns, ...(response.rows || [])]
        .map((row) => row.map(csvCell).join(','))
        .join('\r\n');
      const blob = new Blob([`\uFEFF${csv}`], { type: 'text/csv;charset=utf-8' });
      const url = URL.createObjectURL(blob);
      const anchor = document.createElement('a');
      anchor.href = url;
      anchor.download = `cengyan-result-${new Date().toISOString().replace(/[:.]/g, '-')}.csv`;
      document.body.appendChild(anchor);
      anchor.click();
      anchor.remove();
      // 给浏览器一点时间启动下载，再释放 Blob URL，避免下载被过早中断。
      window.setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (reason) {
      reportQueryError(reason instanceof Error ? reason.message : '导出 CSV 失败');
    } finally {
      exportingRef.current = false;
      setExporting(false);
      setProgress('');
    }
  };
  runQueryRef.current = () => { void runQuery(); };
  const editorMount: OnMount = (editor) => { editorRef.current = editor; editor.addCommand(2048 | 3, () => { runQueryRef.current(); }); };
  useEffect(() => { let live = true; void import('./monaco').then(() => { if (live) setEditorReady(true); }); return () => { live = false; }; }, []);
  useEffect(() => { if (active) editorRef.current?.layout(); }, [active]);
  return <div className="query-page"><Row gutter={[18, 18]}><Col span={24}><Card className="editor-card" bordered={false}><div className="editor-toolbar"><div className="editor-file"><Tag color="geekblue">GQL</Tag></div><Button type="text" size="small" icon={<Trash2 size={14} />} onClick={() => { setQuery(''); editorRef.current?.setValue(''); }}>清空</Button></div>{editorReady ? <Editor height="350px" language="gql" theme="vs" value={query} onChange={(value) => setQuery(value || '')} onMount={editorMount} options={{ minimap: { enabled: false }, fontSize: 13, lineNumbers: 'on', lineNumbersMinChars: 3, lineDecorationsWidth: 8, padding: { top: 14, bottom: 14 }, scrollBeyondLastLine: false, wordWrap: 'on', roundedSelection: false, automaticLayout: true, tabSize: 2 }} /> : <div className="editor-pending">正在打开编辑器…</div>}{blocked && <Alert type="warning" showIcon message="索引重建中，暂时不能提交 GQL。" />}<div className="editor-footer"><Text type="secondary">{progress || '多条语句用分号分隔，服务端顺序执行并返回最后一条 · Ctrl + Enter'}</Text><Space size={8}>{canWrite && <Tag color="green">读写权限</Tag>}<Button type="primary" icon={<Code2 size={15} />} onClick={() => void runQuery()} loading={running} disabled={!graph || exporting || blocked}>执行查询 <Text className="shortcut">Ctrl ↵</Text></Button></Space></div></Card>{visibleWarning?.showInResults && <Card className="result-card result-error-card" bordered={false}>
    <Alert type="error" showIcon message="查询失败" description={visibleWarning.message} />
  </Card>}
  {(result || running) && <ScriptResults api={api} results={result || []} graphMaxNodes={graphMaxNodes} tableMaxNodes={tableMaxNodes} loading={running} exporting={exporting} onExport={() => void exportCsv()} />}</Col></Row></div>;
}

function ScriptResults({ api, results, loading, graphMaxNodes, tableMaxNodes, exporting, onExport }: { api: CengyanApi; results: ScriptResult[]; loading: boolean; graphMaxNodes: number; tableMaxNodes: number; exporting: boolean; onExport: () => void }) {
  if (!results.length) return <Card className="result-card" bordered={false}><div className="result-card-loading-placeholder" /><div className="result-card-loading-overlay"><Spin description="查询中..." size="small"><div className="result-card-loading-content" /></Spin></div></Card>;
  if (results.length === 1) return <QueryResult api={api} response={results[0].response} elapsedMs={results[0].elapsedMs} graphMaxNodes={graphMaxNodes} tableMaxNodes={tableMaxNodes} loading={loading} exporting={exporting} onExport={onExport} />;
  return <>{results.map((item, index) => <div className="script-result" key={`${index}-${item.statement}`}><div className="script-result-label"><Text type="secondary">第 {index + 1} 条 · {item.elapsedMs} ms</Text><pre>{item.statement}</pre></div><QueryResult api={api} response={item.response} elapsedMs={item.elapsedMs} graphMaxNodes={graphMaxNodes} tableMaxNodes={tableMaxNodes} loading={loading && index === results.length - 1} exporting={exporting} onExport={onExport} /></div>)}</>;
}

function QueryResult({ api, response, elapsedMs, graphMaxNodes, tableMaxNodes, loading, exporting, onExport }: { api: CengyanApi; response: QueryResponse; elapsedMs: number; graphMaxNodes: number; tableMaxNodes: number; loading?: boolean; exporting: boolean; onExport: () => void }) {
  const columns = response.columns || [];
  const rows = response.rows || [];
  const [view, setView] = useState('table');
  useEffect(() => { setView('table'); }, [response]);
   const tableColumns: TableProps<Record<string, string>>['columns'] = columns.map((column) => ({ title: column, dataIndex: column, key: column }));
   const displayLimit = Math.max(1, tableMaxNodes || MAX_TABLE_ROWS);
   const displayRows = rows.slice(0, displayLimit);
   const data = displayRows.map((row, rowIndex) => Object.fromEntries(columns.map((column, index) => [column, tableCellText(row[index])]).concat([['key', String(rowIndex)]])) as Record<string, string>);
   const tabs: TabsProps['items'] = [
       { key: 'table', label: '表格', children: <Table className="result-data-table" size="small" rowKey="key" showHeader tableLayout="auto" scroll={{ x: 'max-content', y: 330 }} columns={tableColumns} dataSource={data} pagination={{ pageSize: 100, showSizeChanger: true, pageSizeOptions: ['50', '100', '200'], showTotal: (total, range) => `${range[0]}-${range[1]} / ${total} 条` }} /> },
      { key: 'graph', label: '关系图', children: view === 'graph' ? <QueryGraph api={api} rows={rows} maxNodes={graphMaxNodes} /> : null },
   ];
   return <Card className="result-card" bordered={false}><div className="result-heading"><div><Title level={4}>查询结果</Title><Text type="secondary">{columns.length ? `${rows.length} 行 · ${elapsedMs} ms${rows.length > displayLimit ? ` · 前 ${displayLimit} 行可分页查看` : ''}` : `完成，影响 ${response.rowsAffected || 0} 行 · ${elapsedMs} ms`}</Text></div>{columns.length && <Button icon={<Download size={15} />} loading={exporting} disabled={exporting || loading} onClick={onExport}>导出 CSV</Button>}</div>{columns.length && rows.length > displayLimit && <Alert className="result-limit-alert" type="info" showIcon message={`当前查询共 ${rows.length} 行，表格最多展示前 ${displayLimit} 行；导出 CSV 会重新执行查询并导出全部结果。`} />}{columns.length ? <Tabs className="result-tabs" activeKey={view} onChange={setView} destroyOnHidden items={tabs} /> : <div className="success-result"><Check size={20} /><span>语句执行成功</span></div>}{loading && <div className="result-card-loading-overlay"><Spin description="查询中..." size="small"><div className="result-card-loading-content" /></Spin></div>}</Card>;
}

function csvCell(value: unknown) {
  if (value == null) return '';
  const text = typeof value === 'object' ? JSON.stringify(value) : String(value);
  return /[",\r\n]/.test(text) ? `"${text.replaceAll('"', '""')}"` : text;
}

function tableCellText(value: unknown) {
  if (value === null || value === undefined) return '';
  if (typeof value === 'object') {
    try {
      return JSON.stringify(value);
    } catch {
      return String(value);
    }
  }
  return String(value);
}
