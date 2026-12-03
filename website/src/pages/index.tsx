import Link from '@docusaurus/Link';
import useBaseUrl from '@docusaurus/useBaseUrl';
import Layout from '@theme/Layout';
import styles from './index.module.css';

const features = [
  {
    title: '契约优先',
    description:
      '所有跨服务消息由 Shared Contracts JSON Schema 校验，字段与状态不私自定义，接口演进有据可循。',
  },
  {
    title: 'DAG 编排',
    description:
      '严格校验的 YAML 定义、依赖波次推进、扇出/扇入汇聚与确定的完成语义，非法 DAG 在入口即被拒绝。',
  },
  {
    title: '权威状态',
    description:
      'PostgreSQL 保存 Workflow、Execution 与控制状态；乐观并发与事务 Outbox 避免状态和事件双写不一致。',
  },
  {
    title: '可替换传输',
    description:
      '业务只依赖 Transport 端口。Redis Streams 提供消费组、ACK、Pending 回收与死信流，后续可接入 MQ/RPC。',
  },
];

export default function Home() {
  const logo = useBaseUrl('/img/logo.svg');

  return (
    <Layout
      title="NeoFlow 分布式工作流控制面"
      description="HelpenX 分布式工作流控制面：DAG 编排、执行授权与可靠状态收敛。"
    >
      <header className={styles.heroBanner}>
        <div className="container">
          <img className={styles.heroLogo} src={logo} alt="NeoFlow" />
          <h1 className={styles.heroTitle}>NeoFlow</h1>
          <p className={styles.heroSubtitle}>
            HelpenX 分布式工作流控制面。负责 Workflow 生命周期、DAG 编排、执行授权与状态收敛，
            通过共享契约驱动 NeoTask 执行面。
          </p>
          <div className={styles.buttons}>
            <Link className="button button--primary button--lg" to="/docs">
              阅读文档
            </Link>
            <Link
              className="button button--secondary button--lg"
              href="https://github.com/neopen/neoflow"
            >
              GitHub
            </Link>
          </div>
        </div>
      </header>

      <main>
        <section className={styles.features}>
          <div className="container">
            <div className={styles.grid}>
              {features.map((feature) => (
                <article className={styles.card} key={feature.title}>
                  <h2>{feature.title}</h2>
                  <p>{feature.description}</p>
                </article>
              ))}
            </div>
          </div>
        </section>

        <section className={styles.status}>
          <div className="container">
            <p>
              <strong>当前状态：</strong>v0.1 工程底座、定义管理与 DAG 已交付；v0.2 的
              Redis Streams 传输、运行时注册与心跳已可用，调度与 Assignment 正在推进。
            </p>
            <p>
              <Link to="/docs/roadmap">查看路线图</Link>
              <span className={styles.separator}>·</span>
              <Link to="/docs/architecture">了解架构</Link>
            </p>
          </div>
        </section>
      </main>
    </Layout>
  );
}
