# runv8 の入出力をコードでたどる

[English](README.md)

runv8 v0.2.1 で、どこに何を頼み、返事をいつ確定するかを説明します。**サンドボックス**は
コンテナランタイムが Pod とそのネットワーク環境を扱う単位です。**タスク**はランタイムの
操作 API から見たコンテナです。**Host** は Linux プロセスで、中に V8 の **isolate**
（JavaScript の実行環境）を作ってアプリを動かします。**Front** は Pod のネットワーク内に
ある HTTP の入口です。

## Pod を受け取ってアプリを起動する

1. kubelet が containerd または CRI-O に Pod の準備を頼みます。ランタイムはコンテナの種類や
   サンドボックス ID などが入った起動用ディレクトリ（OCI バンドル）を Shim に渡します。
   Shim は `start` で Pod ごとの操作窓口 TaskService を用意するよう依頼し、ソケットの
   アドレスを出力します。ランタイムは Manager 内のその窓口に `Create`、`Start`、`State`、
   `Kill`、`Wait`、`Delete` を送ります。
2. Gateway 構成では、配置用 Manager が共有 Pod の担当範囲と Host の共有グループを決め、その範囲を
   担当する Gateway にサンドボックスを割り当てて記録します。Gateway は、引き渡しのときに別途受け取った
   Host の共有グループと、モジュールごとに共有先を分けるかどうかの指定を使います。依頼が Gateway に届いた
   可能性がある場合、受け取りの返事がなければ、送った側には結果が分かりません。同じサンドボックスのコンテナは
   その割当を使います。`group_by: image` の共有 Pod では、アプリ作成時に検査済みモジュールの
   ダイジェストでも共有先を絞ります。Single Manager 構成では、一つのプロセスがこれらを担当します。
   専用 Pod には Pod 自身の cgroup に Host を作り、Linux が CPU とメモリの上限を適用します。
3. TaskService はバンドルとモジュールを読み、作成を依頼します。Manager は今回のタスクの記録と
   Host 上の枠を予約します。Host の新設が必要なら Supervisor が Linux プロセスを起動し、追跡します。
   アプリの場合、`Prepare` でモジュール、ヒープ上限、環境変数、バインディングの名前を Host に渡します。
   `Create` の成功は準備が確定したことを示します。`Start` は `Initialize` でモジュールを評価させます。
   Manager は成功の返事が現在のタスクに対応し、起動できる状態が続いていることを確認して実行中にします。

## HTTP から JavaScript を呼び、結果を返す

1. Manager の Front は Pod 内で実行中のアプリが一つに決まるときに依頼を渡します。候補がない場合と
   複数ある場合はエラーになります。`group_by: image` の共有 Pod では Go 側で受け付けます。それ以外の
   Pod では、Manager は条件を満たす Host に受付用ソケットの複製を渡せます。Host が受付開始を知らせる
   までは Go 側で受け付けます。Host が引き受けなければ、Go 側が受付を続けることがあります。
   Host が依頼を引き受けるときは、状態を守るロックの中で許可と対象タスクを確かめます。Host が複製を
   持ったまま Go 側で受付を再開することもあります。
2. どちらの入口からも Host の同じ受付処理に進みます。Host は空き枠、取り消し、期限を確認し、
   モジュールの `handle(input)` に依頼の内容を渡すか、Workers 形式の `fetch(request, env)` を
   呼びます。Front は戻り値のステータス、ヘッダー、本文から HTTP 応答を作ります。
   [JavaScript の利用例](../examples/README.md)
3. アプリが外向きの `fetch()` を呼ぶと、Host は **road** という Unix ソケットで Manager に接続を
   頼めます。Manager はどの Host からどのタスクの起動に対して来た依頼か確かめ、Pod のネットワーク
   内で名前を解決し、接続済みのソケットを渡します。その接続で Host が HTTP または HTTPS を処理します。
   ファイルの読み取りを許可するバインディングの場合は、Manager が宣言されたボリュームを照合し、
   書き換えられないファイルのコピーを渡します。受け取り側は、渡されたファイルやソケットを指す番号
   （ファイル記述子）を自分で閉じます。
4. ネットワークからの返事やタイマーで、待っている処理を再開できます。依頼を送った後に HTTP の相手が
   切断すると、相手には実行結果が分からない場合があります。Manager が Host に送った依頼の結果は
   Manager が取り込みます。応答用の容量は、送信を終えるか応答を捨てるまで確保します。

## 停止、終了の通知、復旧

Manager は停止を記録する前に新しい HTTP 依頼を受け付ける許可を取り消します。通常の `End` は実行中
の処理を待ち、強制の `End` は中断できます。`accepted` は Host が停止依頼を受理したことだけを示します。
破棄の報告は別に送られ、Manager が先に受け取ることもあります。Host に受け入れられたアプリの終了は、
Manager が破棄の報告を対象タスクと Host に照合するか、割当先 Host の終了を確認してから確定します。
タスクの解放に先立ち、未処理の実行結果も確定させます。`Forget` で破棄済みタスクの記録を Host から
解放します。Host が終了した場合は、そのプロセスが実際に引き受けていたタスクの終了を処理し、すでに
確定した終了結果を保ちます。

containerd は `Wait` で終了コードと終了時刻を受け取ります。CRI-O は終了通知用ディレクトリに現れる
コンテナ ID 名の空ファイルも監視します。runv8 は `Create` を確定する前に、名前を変えてそのディレクトリに
移せる通知用ファイルを準備し、通知に失敗すると再試行します。準備したファイルを置くディレクトリを
ロックしているので、前の担当が終了した後に通知を引き継げます。サンドボックスの TaskService が終了した場合、
Manager はそのサンドボックスの許可を取り消し、対象タスクの終了を処理します。処理の結果が確定するまで、
関係する共有グループの新規作成を止めます。終了したコンテナは kubelet が Pod の再起動ポリシーに従って扱います。

## 変更する箇所を探す

| 変えたいこと | 読み始める場所 |
| --- | --- |
| ランタイムが操作窓口を見つける方法や `Create`、`Start`、`Wait` の返事 | [Shim](../internal/adapters/bootstrap/shim)、[TaskService](../internal/adapters/task/taskservice) |
| アプリの起動指定と資源の上限を受け入れる条件 | [OCI バンドルの読み込み](../internal/adapters/oci)、[アプリの指定の規則](../internal/workload/domain) |
| Pod を一緒に動かせる条件と管理担当の割当 | [配置の規則](../internal/placement/domain)、[割当手順](../internal/placement/usecase) |
| 作成・起動が確定する時点や HTTP の送り先 | [起動から終了までの手順](../internal/node/usecase)、[経路の規則](../internal/node/domain/routing)、[Go の Front](../internal/adapters/http) |
| Go と Rust の間で渡す項目や返事 | [Go 側の通信形式](../internal/adapters/hostlink/hostproto)、[Rust 側の入出力](../host/src/adapters) |
| 実行の上限、JavaScript の再開、Host での直接受付 | [実行の規則](../host/crates/execution/src)、[実行手順](../host/crates/runtime/src)、[Host の同期処理](../host/src/driver) |
| モジュールが JavaScript から使う機能 | [Workers の実装](../host/src/adapters/workers) |
| Pod のネットワークやファイルへのアクセス | [権限の規則](../internal/node/domain/access)、[Egress](../internal/adapters/linux/egress) |
| プロセスの起動や、終了を確認して資源を片付ける手順 | [Supervisor](../internal/adapters/linux/process/supervisor)、[復旧手順](../internal/node/usecase/recover)、[Manager](../internal/adapters/roles/manager) |
| コンテナランタイムへの終了通知 | [containerd](../internal/adapters/containerd)、[CRI-O](../internal/adapters/crio) |

タスク、サンドボックス、Host の割当の状態は Manager が持ちます。Host の driver は実行の受付、開始、
終了を同期し、isolate は V8 のワーカースレッドが所有します。タスクのキーにはタスク ID、Manager の
起動 ID、担当との接続を区別する ID、作成の連番が入ります。Host から来た結果を適用するときは、
タスクのキーと Host プロセスの起動を照合します。通信上の依頼 ID はメッセージと返事を対応付けます。
実行の連番はタスク内の呼び出し一件を識別します。状態の確認と更新は同じロック内で行います。
外部の処理を待った後は、結果を適用する前に関係する識別子をもう一度確かめます。

[Go の組み立て](../internal/wiring)は、外部の入出力を扱うアダプターと、処理の手順や規則を結び付けます。
手順は必要な操作をインターフェースや引数の関数で受け取ります。Rust でも外側の driver やアダプターが
実行手順と規則を使い、Linux やソケット、V8 の操作を扱います。
