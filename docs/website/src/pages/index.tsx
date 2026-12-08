import Link from '@docusaurus/Link';
import Layout from '@theme/Layout';
import styles from './index.module.css';

const features = [
  {
    index: '01',
    label: 'Contract-first',
    title: '契约优先',
    description:
      '所有跨服务消息由 Shared Contracts JSON Schema 校验。字段、状态与版本演进都有明确边界，拒绝私自定义。',
  },
  {
    index: '02',
    label: 'Deterministic DAG',
    title: '确定性编排',
    description:
      '严格校验的 YAML 定义、依赖波次推进、扇出与扇入汇聚。非法 DAG 在入口即被拒绝，不把歧义留到运行时。',
  },
  {
    index: '03',
    label: 'Execution authority',
    title: '授权与代际',
    description:
      '每次派发创建新的 Assignment、Lease 与 FencingToken。接受截止、续租、过期回收与旧代际拒绝都在控制面收口。',
  },
  {
    index: '04',
    label: 'Safe recovery',
    title: '安全恢复',
    description:
      '心跳失联先对账，再按 ReplaySafety 决策：SAFE 自动重排，其余转人工或中止。检查点恢复上下文随新任务下发。',
  },
];

const meta = ['DAG orchestration', 'Lease & Fencing', 'ReplaySafety', 'Outbox delivery'];

export default function Home() {
  return (
    <Layout
      title="NeoFlow · 分布式工作流控制面"
      description="HelpenX 分布式工作流控制面：DAG 编排、执行授权与可靠状态收敛。"
    >
      <header className={styles.hero}>
        <div className={`container ${styles.heroGrid}`}>
          <div className={styles.copy}>
            <span className={styles.eyebrow}>
              <span className={styles.eyebrowDot} />
              HelpenX Control Plane
            </span>
            <h1 className={styles.title}>NeoFlow</h1>
            <p className={styles.lead}>
              面向长流程与多 Agent 的分布式工作流控制面。负责 Workflow 生命周期、DAG
              编排、执行授权、故障恢复与状态收敛，通过共享契约驱动 NeoTask 执行面。
            </p>
            <ul className={styles.meta}>
              {meta.map((item) => (
                <li key={item}>{item}</li>
              ))}
            </ul>
            <div className={styles.actions}>
              <Link className={styles.primaryAction} to="/docs/quickstart">
                快速开始
                <span aria-hidden="true">→</span>
              </Link>
              <Link className={styles.secondaryAction} to="/docs">
                阅读文档
              </Link>
            </div>
          </div>

          <div className={styles.visual}>
            <div className={styles.visualBar}>
              <span>Control plane</span>
              <span className={styles.online}>
                <span className={styles.onlineDot} />
                online
              </span>
            </div>
            <svg
              className={styles.diagram}
              viewBox="0 0 520 372"
              role="img"
              aria-label="NeoFlow 控制面编排示意图"
            >
              <path className={styles.edge} d="M230 77H290" />
              <path className={styles.edge} d="M135 106V168" />
              <path className={styles.edge} d="M385 106V168" />
              <path className={styles.edgeAccent} d="M233 197H287" />
              <path className={styles.edge} d="M135 226V266H260V292" />
              <path className={styles.edge} d="M385 226V266H260V292" />

              <circle className={styles.dot} cx="260" cy="77" r="3" />
              <circle className={styles.dotAccent} cx="260" cy="197" r="3" />
              <circle className={styles.dot} cx="260" cy="266" r="3" />

              <g>
                <rect className={styles.node} x="40" y="48" width="190" height="58" rx="10" />
                <text className={styles.nodeTitle} x="58" y="74">
                  Workflow
                </text>
                <text className={styles.nodeMeta} x="58" y="92">
                  DEFINE
                </text>
              </g>
              <g>
                <rect className={styles.node} x="290" y="48" width="190" height="58" rx="10" />
                <text className={styles.nodeTitle} x="308" y="74">
                  Execution
                </text>
                <text className={styles.nodeMeta} x="308" y="92">
                  PLAN
                </text>
              </g>
              <g>
                <rect
                  className={`${styles.node} ${styles.nodeAccent}`}
                  x="40"
                  y="168"
                  width="190"
                  height="58"
                  rx="10"
                />
                <text className={styles.nodeTitle} x="58" y="194">
                  Assignment
                </text>
                <text className={styles.nodeMetaAccent} x="58" y="212">
                  AUTHORIZE
                </text>
              </g>
              <g>
                <rect className={styles.node} x="290" y="168" width="190" height="58" rx="10" />
                <text className={styles.nodeTitle} x="308" y="194">
                  NeoTask
                </text>
                <text className={styles.nodeMeta} x="308" y="212">
                  EXECUTE
                </text>
              </g>
              <g>
                <rect className={styles.nodeState} x="170" y="292" width="180" height="54" rx="10" />
                <text className={styles.nodeTitleState} x="188" y="316">
                  State
                </text>
                <text className={styles.nodeMetaState} x="188" y="334">
                  CONVERGE
                </text>
              </g>
            </svg>
            <div className={styles.stack}>
              <span>JSON Schema</span>
              <span>PostgreSQL</span>
              <span>Redis Streams</span>
            </div>
          </div>
        </div>
      </header>

      <main>
        <section className={styles.section}>
          <div className="container">
            <div className={styles.sectionHeader}>
              <p className={styles.kicker}>Core capabilities</p>
              <h2 className={styles.sectionTitle}>把复杂留给控制面</h2>
              <p className={styles.sectionLead}>
                任务队列无法回答“下一步该运行什么、由谁运行、哪个结果仍然权威”。NeoFlow
                把这些决定收敛到一套可验证的控制面。
              </p>
            </div>

            <div className={styles.features}>
              {features.map((feature) => (
                <article className={styles.feature} key={feature.index}>
                  <div className={styles.featureTop}>
                    <span className={styles.featureIndex}>{feature.index}</span>
                    <span className={styles.featureLabel}>{feature.label}</span>
                  </div>
                  <h3>{feature.title}</h3>
                  <p>{feature.description}</p>
                </article>
              ))}
            </div>
          </div>
        </section>

        <section className={styles.statusSection}>
          <div className={`container ${styles.statusPanel}`}>
            <div>
              <p className={styles.kicker}>Status · v0.3 control plane</p>
              <h2 className={styles.statusTitle}>可靠执行的控制面已成形</h2>
              <p className={styles.statusLead}>
                定义与调度、Assignment/Lease/Fencing、取消/暂停/恢复、超时重试、检查点、
                ReplaySafety 恢复、心跳对账、Outbox 死信与基础指标均已可用。NeoTask 1.x
                尚未接入 NeoFlow consumer/reporter，真实执行面闭环仍依赖契约兼容 Worker 验证。
              </p>
            </div>
            <div className={styles.statusLinks}>
              <Link className={styles.statusLink} to="/docs/quickstart">
                <span>本地运行</span>
                <span aria-hidden="true">→</span>
              </Link>
              <Link className={styles.statusLink} to="/docs/roadmap">
                <span>版本与边界</span>
                <span aria-hidden="true">→</span>
              </Link>
              <Link className={styles.statusLink} to="/docs/architecture">
                <span>了解架构</span>
                <span aria-hidden="true">→</span>
              </Link>
            </div>
          </div>
        </section>
      </main>
    </Layout>
  );
}
