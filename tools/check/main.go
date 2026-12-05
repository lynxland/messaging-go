// Command check 是本仓库唯一的质量门禁入口：格式、静态检查、构建、单元测试、竞态检测、
// 各模块脱离工作区的独立构建都在这里按固定顺序执行，任何一项失败即中止。
//
//	go run ./tools/check -fast     # 提交前：fmt + vet + build
//	go run ./tools/check           # 推送前：以上 + test + race + standalone build
//	go run ./tools/check install   # 启用仓库内的 git hooks，让上面两档自动执行
//	go run ./tools/check bump <commit>   # 把各子模块对已发布模块的引用升到已推送的 commit 或 tag
//
// 做成 Go 程序而不是 Makefile：团队里有人用 Windows，没有 make；而 go run 零依赖、跨平台。
// 它只依赖标准库，不属于任何发布模块。
package main

import (
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	// modulePattern 覆盖 go.work 里的全部模块。
	modulePattern = "github.com/lynxland/messaging-go/..."
	// rootModule 是各子模块 go.mod 中引用的根模块路径。
	rootModule = "github.com/lynxland/messaging-go"
)

// publishedModules 是本仓库发布、并会被其他子模块引用的模块：根模块，以及被两个 Kafka 驱动
// 共用的 contrib/kafkacommon。子模块对它们的引用必须指向已推送的提交，bump 把这些引用一起升级。
var publishedModules = []string{
	rootModule,
	rootModule + "/contrib/kafkacommon",
}

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "install":
			if err := install(); err != nil {
				fail("install: %v", err)
			}
			return
		case "bump":
			if err := bump(os.Args[2:]); err != nil {
				fail("bump: %v", err)
			}
			return
		}
	}
	fast := flag.Bool("fast", false, "只运行提交前的快速检查（fmt + vet + build）")
	flag.Parse()
	if err := run(*fast); err != nil {
		fail("%v", err)
	}
}

// step 是一道检查。fn 返回非 nil 即失败，整个门禁中止。
type step struct {
	name string
	fn   func(root string) error
}

func run(fast bool) error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	steps := []step{
		{"gofmt", gofmtStep},
		{"go vet", goStep("vet", modulePattern)},
		{"go build", goStep("build", modulePattern)},
	}
	if !fast {
		steps = append(steps,
			step{"go test", goStep("test", modulePattern, "-count=1")},
			step{"go test -race", goStep("test", "-race", modulePattern, "-count=1")},
			step{"standalone vet", standaloneStep},
		)
	}
	for _, s := range steps {
		fmt.Printf("==> %s\n", s.name)
		if err := s.fn(root); err != nil {
			return fmt.Errorf("%s: %w", s.name, err)
		}
	}
	fmt.Println("OK: 全部检查通过")
	return nil
}

// goStep 在仓库根目录执行一条 go 命令，输出直接透传到终端。
func goStep(args ...string) func(string) error {
	return func(root string) error {
		cmd := exec.Command("go", args...)
		cmd.Dir = root
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		return cmd.Run()
	}
}

// gofmtStep 用 gofmt -l 列出未格式化的文件。只检查不改写：门禁不能悄悄修改代码。
func gofmtStep(root string) error {
	out, err := exec.Command("gofmt", "-l", ".").Output()
	if err != nil {
		return fmt.Errorf("gofmt: %v", err)
	}
	if files := strings.TrimSpace(string(out)); files != "" {
		return fmt.Errorf("以下文件未格式化，运行 gofmt -w .：\n%s", files)
	}
	return nil
}

// standaloneStep 让每个子模块脱离工作区独立通过 vet：业务方引用它时就是这种状态。
// 工作区会用本地源码互相掩盖跨模块的不兼容，这一步专门抓它。用 vet 而不是 build：
// 子模块的集成测试引用了根模块 internal 包的 API，build 不编译 _test 文件，抓不到这类不兼容。
func standaloneStep(root string) error {
	return eachModule(root, func(rel, dir string) error {
		fmt.Printf("  -> %s\n", rel)
		if err := goOff(dir, "vet", "./..."); err != nil {
			return fmt.Errorf("%s: 子模块脱离工作区后无法通过 vet（通常是 go.mod 对根模块或 contrib/kafkacommon 的引用"+
				"落后于本地改动，被引用模块推送后运行 go run ./tools/check bump <commit> 升级引用）: %w", rel, err)
		}
		return nil
	})
}

// goOff 在 dir 下脱离工作区执行一条 go 命令（GOWORK=off），输出透传到终端。
// GOWORK=off 是必须的：工作区开启时 go.work 接管依赖解析，go get 不会修改 go.mod。
func goOff(dir string, args ...string) error {
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}

// goOffOutput 与 goOff 相同，但把输出返回给调用方而不是透传到终端。
func goOffOutput(dir string, args ...string) (string, error) {
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// eachModule 遍历仓库里的全部子模块（不含根模块），对每个含有 go.mod 的目录调用 fn。
// 子模块内部不再有嵌套模块，命中后不再往下找。
func eachModule(root string, fn func(rel, dir string) error) error {
	return filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return nil
		}
		if d.Name() == ".git" {
			return filepath.SkipDir
		}
		if path == root {
			return nil
		}
		if _, err := os.Stat(filepath.Join(path, "go.mod")); err != nil {
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		if err := fn(rel, path); err != nil {
			return err
		}
		return filepath.SkipDir
	})
}

// repoRoot 返回仓库根目录（go.work 所在处），从当前目录向上查找。
func repoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.work")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("找不到 go.work：请在仓库内运行")
		}
		dir = parent
	}
}

// install 把 git 的 hooks 目录指向仓库内的 .githooks，让提交 / 推送前的检查自动执行。
// core.hooksPath 不随仓库克隆走，所以需要一个显式的启用动作。
func install() error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(root, ".githooks", "pre-commit")); err != nil {
		return fmt.Errorf(".githooks/pre-commit 不存在：%v", err)
	}
	cmd := exec.Command("git", "config", "core.hooksPath", ".githooks")
	cmd.Dir = root
	if err := cmd.Run(); err != nil {
		return err
	}
	fmt.Println("已启用 git hooks（core.hooksPath=.githooks）：提交前跑快速检查，推送前跑全量检查。")
	return nil
}

// bump 把各子模块对已发布模块（publishedModules）的引用升到 revision，并整理依赖。它不提交：改动留在
// 工作区，由调用方按足迹暂存，门禁照常把关。
//
// 这是发布流程的第二步（第一步是把被引用模块的改动推上去）。revision（commit 或 tag）必须已经在远程：
// 解析版本要从模块代理或仓库拉取它，没推上去的本地提交解析不到。之所以要显式给出而不是默认 HEAD：
// HEAD 可能还没推，而且"升到哪个提交"是发布决策。
//
// 先把全部版本解析完再动任何文件：解析失败时工作区保持原样，不会留下改了一半的 go.mod。
// 写入用 go mod edit 而不是 go get：子模块的 go.mod 里可能还留着解析不到的引用——比如新模块
// 首次发布前的占位版本——go get 一开始加载模块图就会失败。go mod edit 不做任何解析，随后的
// go mod tidy 等全部引用都指向已推送的提交之后再统一校验。
func bump(args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("用法：go run ./tools/check bump <commit>（commit 或 tag，必须已推送到远程）")
	}
	root, err := repoRoot()
	if err != nil {
		return err
	}
	revision := args[0]
	commit, err := gitOutput(root, "rev-parse", "--verify", "--quiet", revision+"^{commit}")
	if err != nil {
		return fmt.Errorf("无法解析 %q", revision)
	}
	if err := gitIn(root, "merge-base", "--is-ancestor", revision, "origin/main"); err != nil {
		return fmt.Errorf("%s 还不在 origin/main 上：请先推送被引用模块的改动再升级引用", revision)
	}

	// 第一遍只读：找出引用了已发布模块的子模块。独立的工具模块、没有引用的模块不被误改。
	type target struct {
		rel, dir string
		modules  []string // 它引用到的已发布模块
	}
	var targets []target
	err = eachModule(root, func(rel, dir string) error {
		mod, err := os.ReadFile(filepath.Join(dir, "go.mod"))
		if err != nil {
			return err
		}
		var modules []string
		for _, module := range publishedModules {
			if requiredBy(mod, module) {
				modules = append(modules, module)
			}
		}
		if len(modules) > 0 {
			targets = append(targets, target{rel: rel, dir: dir, modules: modules})
		}
		return nil
	})
	if err != nil {
		return err
	}

	// 只解析确实被引用到的模块：目标 revision 上可能还没有较晚加入的模块。
	versions := map[string]string{}
	for _, t := range targets {
		for _, module := range t.modules {
			if _, done := versions[module]; done {
				continue
			}
			v, err := versionAt(module, strings.TrimSpace(string(commit)))
			if err != nil {
				return fmt.Errorf("解析 %s 在 %s 上的版本：%w", module, revision, err)
			}
			versions[module] = v
		}
	}

	// 第二遍写入。
	fmt.Printf("==> 升级各子模块对已发布模块的引用到 %s\n", revision)
	for _, module := range publishedModules {
		if v, ok := versions[module]; ok {
			fmt.Printf("  %s => %s\n", module, v)
		}
	}
	for _, t := range targets {
		edits := make([]string, 0, len(t.modules))
		for _, module := range t.modules {
			edits = append(edits, "-require="+module+"@"+versions[module])
		}
		fmt.Printf("  -> %s\n", t.rel)
		if err := goOff(t.dir, append([]string{"mod", "edit"}, edits...)...); err != nil {
			return fmt.Errorf("%s: go mod edit: %w", t.rel, err)
		}
		if err := goOff(t.dir, "mod", "tidy"); err != nil {
			return fmt.Errorf("%s: go mod tidy: %w", t.rel, err)
		}
	}
	fmt.Printf("已升级 %d 个模块。下一步：按路径暂存它们的 go.mod / go.sum，提交后推送（pre-push 会跑全量门禁）。\n", len(targets))
	return nil
}

// requiredBy 判断 go.mod 的内容里是否有对 module 的 require：块状写法行首就是模块路径，
// 单行写法行首是 require 关键字，两种都要认。
func requiredBy(mod []byte, module string) bool {
	// \s+\S+ 而不是空白后接版本号：module 是其他模块路径的前缀（根模块之于 contrib/*），
	// 必须把路径后的第一个字符限定为空白，才不会把更长的路径误判成对它的引用。
	re := `(?m)^\s*(require\s+)?` + regexp.QuoteMeta(module) + `\s+\S+`
	return regexp.MustCompile(re).Match(mod)
}

// versionAt 返回 module 在 commit 上的规范版本：模块自己的发布 tag 指向这个提交时是 tag 名，
// 否则是伪版本。在哪一步查询由 go 说了算（tag 必须是它认可的版本号）。
// 在一个临时的空模块里查询，避免被查询目录自己的 go.mod 干扰。
//
// 按提交哈希而不是调用方给的 tag 去查：同一个提交上各模块的 tag 版本号并不总是齐头并进
// （很少改动的模块会落后）。拿根模块的 tag 去问别的模块，go 会把它翻译成 `<模块目录>/vX.Y.Z`，
// 版本号对不上时整个解析都会失败。
func versionAt(module, commit string) (string, error) {
	dir, err := os.MkdirTemp("", "messaging-check-bump-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module check.bump\n\ngo 1.25\n"), 0o666); err != nil {
		return "", err
	}
	out, err := goOffOutput(dir, "list", "-m", module+"@"+commit)
	if err != nil {
		// 带上 go 的原始输出：解析失败多半是没权限（没配 GOPRIVATE / 凭据）或版本不存在，
		// 只给一个退出码无从排查。
		return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(out))
	}
	fields := strings.Fields(out)
	if len(fields) != 2 {
		return "", fmt.Errorf("无法从 %q 解析版本", strings.TrimSpace(out))
	}
	return fields[1], nil
}

// gitOutput 在仓库根目录执行一条 git 命令并返回标准输出。
func gitOutput(root string, args ...string) ([]byte, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	return out, nil
}

// gitIn 在仓库根目录执行一条只看退出码的 git 命令。
func gitIn(root string, args ...string) error {
	cmd := exec.Command("git", args...)
	cmd.Dir = root
	return cmd.Run()
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "check: "+format+"\n", args...)
	os.Exit(1)
}
