# session-service Specification

## Purpose
定义可写数据卷在多个本机服务进程间的唯一所有权边界。

## ADDED Requirements

### Requirement: 数据卷单进程独占

服务 SHALL 在访问可写 session Journal、创建/恢复 session 或修复 Journal 尾部之前，取得该数据卷覆盖服务生命周期的操作系统级独占锁。锁 SHALL 由卷 owner 持有至服务关闭完成或进程退出；单次 append 不得重新获取卷锁。若锁被其他进程持有，服务 SHALL 以 volume-already-open/409 和 storage-owner 约束详情明确拒绝成为该卷 owner，且不得以该进程尝试修复或写入卷内容。此合同只保证同一操作系统提供的文件锁语义，不构成分布式锁承诺。

#### Scenario: 第二服务打开同一卷
- **WHEN** 进程 A 已持有数据卷的可写生命周期锁，进程 B 尝试打开同一卷
- **THEN** B 在打开可写 Journal 或执行恢复前明确失败，不静默等待接管、不降级为可写且不修改该卷

#### Scenario: 同一卷的路径别名
- **WHEN** 两个进程通过不同路径表示同一数据卷并分别请求可写访问
- **THEN** OS 锁按同一卷身份阻止第二个 owner

#### Scenario: 独立数据卷
- **WHEN** 两个进程分别打开互不相同的数据卷
- **THEN** 两个卷可分别取得 owner 并独立服务

#### Scenario: owner 正常关闭
- **WHEN** 卷 owner 关闭服务
- **THEN** 服务先完成既有 session/Journals 关闭，再释放卷生命周期锁，之后另一个进程可取得 owner 并恢复

#### Scenario: owner 进程异常退出
- **WHEN** 持锁进程异常终止
- **THEN** 操作系统回收进程锁，后续进程可显式打开并按原恢复合同校验数据；锁不代表未提交内容已持久化
