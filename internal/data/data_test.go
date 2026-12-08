package data

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	filterexpr "github.com/go-kratos/kratos-layout/pkg/aip/filtering"
	pagegorm "github.com/go-kratos/kratos-layout/pkg/gormquery"

	"github.com/go-kratos/kratos-layout/pkg/idem"

	"github.com/go-kratos/kratos-layout/internal/biz"
	"github.com/go-kratos/kratos-layout/internal/conf"
	"github.com/go-kratos/kratos-layout/pkg/aip/pagination"
	storagev1 "github.com/go-kratos/kratos-layout/pkg/storage/v1"
	kratoserrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.einride.tech/aip/filtering"
	"go.einride.tech/aip/ordering"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	_ "modernc.org/sqlite"
)

// newTestRepo runs real GORM queries against the pure-Go SQLite SQL driver.
func newTestRepo(t *testing.T) (biz.TodoRepo, *gorm.DB) {
	t.Helper()
	db, err := stdsql.Open("sqlite", "file:"+t.Name()+"?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	client, err := gorm.Open(sqlite.New(sqlite.Config{Conn: db, DriverName: "sqlite"}), &gorm.Config{TranslateError: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.AutoMigrate(&todoRecord{}); err != nil {
		t.Fatal(err)
	}
	return testTodoRepo(t, &Data{db: client}), client
}

// orderByCreatedAt keeps list assertions deterministic.
func orderByCreatedAt() biz.ListOption {
	return biz.ListOrderBy(ordering.OrderBy{
		Fields: []ordering.Field{{Path: "created_at"}},
	})
}

func TestTodoRepoCRUD(t *testing.T) {
	ctx := context.Background()
	repo, _ := newTestRepo(t)

	created, err := createStoredTodo(ctx, repo, "projects/default", &biz.Todo{Status: biz.TodoStatusActive, Project: "default",
		Title:   "write tests",
		Content: "cover repo CRUD",
	})
	if err != nil {
		t.Fatalf("CreateTodo() error = %v", err)
	}
	if created.ID == uuid.Nil {
		t.Fatal("CreateTodo() did not assign an id")
	}
	if created.CreatedAt.IsZero() || created.UpdatedAt.IsZero() {
		t.Fatal("CreateTodo() did not set timestamps")
	}

	got, err := repo.GetTodo(ctx, &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (created.ID).String()})
	if err != nil {
		t.Fatalf("FindByID() error = %v", err)
	}
	if got.Title != "write tests" || got.Content != "cover repo CRUD" {
		t.Fatalf("FindByID() = %+v, want created todo", got)
	}

	updated, err := updateStoredTodo(ctx, repo, &biz.Todo{Status: biz.TodoStatusActive, Project: "default",
		ID:        created.ID,
		Title:     "write repo tests",
		Content:   "cover repo CRUD",
		Completed: true,
	})
	if err != nil {
		t.Fatalf("UpdateTodo() error = %v", err)
	}
	if updated.Title != "write repo tests" || !updated.Completed {
		t.Fatalf("UpdateTodo() = %+v, want updated title and completed", updated)
	}
	if updated.ID != created.ID {
		t.Fatalf("UpdateTodo() id = %v, want %v", updated.ID, created.ID)
	}

	if _, err := repo.GetTodo(ctx, &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (uuid.Must(uuid.NewV7())).String()}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("FindByID(missing) error = %v, want not found", err)
	}
}

func TestTodoRepoDeleteIsHard(t *testing.T) {
	ctx := context.Background()
	repo, client := newTestRepo(t)

	created, err := createStoredTodo(ctx, repo, "projects/default", &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: "hard delete me"})
	if err != nil {
		t.Fatalf("CreateTodo() error = %v", err)
	}

	if err := repo.DeleteTodo(ctx, &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (created.ID).String()}); err != nil {
		t.Fatalf("DeleteTodo() error = %v", err)
	}

	// Physical deletion removes the row rather than retaining a tombstone.
	var count int64
	if err := client.Model(&todoRecord{}).Where("id = ?", created.ID).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("row after hard delete: count=%d err=%v", count, err)
	}

	// Every read and write path hides it.
	if _, err := repo.GetTodo(ctx, &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (created.ID).String()}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("FindByID() after delete error = %v, want not found", err)
	}
	todos, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), biz.ListPage(pagination.Page{Size: 10}))
	if err != nil {
		t.Fatalf("ListTodos() error = %v", err)
	}
	if len(todos) != 0 {
		t.Fatalf("ListTodos() len = %d, want 0", len(todos))
	}
	if _, err := updateStoredTodo(ctx, repo, &biz.Todo{Status: biz.TodoStatusActive, Project: "default", ID: created.ID, Title: "revive"}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("UpdateTodo() after delete error = %v, want not found", err)
	}
	if err := repo.DeleteTodo(ctx, &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (created.ID).String()}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("DeleteTodo() twice error = %v, want not found", err)
	}
}

func TestTodoRepoListPagination(t *testing.T) {
	ctx := context.Background()
	repo, _ := newTestRepo(t)

	for _, title := range []string{"first", "second", "third"} {
		if _, err := createStoredTodo(ctx, repo, "projects/default", &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: title}); err != nil {
			t.Fatalf("CreateTodo(%q) error = %v", title, err)
		}
	}

	firstPage, cursor, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), orderByCreatedAt(), biz.ListPage(pagination.Page{Size: 2}))
	if err != nil {
		t.Fatalf("ListTodos(first page) error = %v", err)
	}
	if len(firstPage) != 2 {
		t.Fatalf("ListTodos(first page) len = %d, want 2", len(firstPage))
	}
	if firstPage[0].Title != "first" {
		t.Fatalf("ListTodos(first page) title = %q, want first", firstPage[0].Title)
	}

	secondPage, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), orderByCreatedAt(), biz.ListPage(pagination.Page{Size: 2, Cursor: cursor}))
	if err != nil {
		t.Fatalf("ListTodos(second page) error = %v", err)
	}
	if len(secondPage) != 1 {
		t.Fatalf("ListTodos(second page) len = %d, want 1", len(secondPage))
	}
	if secondPage[0].Title != "third" {
		t.Fatalf("ListTodos(second page) title = %q, want third", secondPage[0].Title)
	}

	if _, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), biz.ListPage(pagination.Page{Size: 0})); !kratoserrors.IsBadRequest(err) {
		t.Fatalf("ListTodos(zero limit) error = %v, want bad request", err)
	}
}

// Cursor pagination requires a total order. With no order_by the
// repo falls back to id, which is UUIDv7 and therefore time-ordered, so paging
// covers every row exactly once.
func TestTodoRepoListDefaultOrderIsStable(t *testing.T) {
	ctx := context.Background()
	repo, _ := newTestRepo(t)

	const total = 6
	titles := make([]string, 0, total)
	for i := range total {
		title := string(rune('a' + i))
		if _, err := createStoredTodo(ctx, repo, "projects/default", &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: title}); err != nil {
			t.Fatalf("CreateTodo(%q) error = %v", title, err)
		}
		titles = append(titles, title)
	}

	// Page through without requesting any ordering.
	var paged []string
	var cursor *pagination.Cursor
	for pageNumber := 0; pageNumber < total/2; pageNumber++ {
		page, next, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), biz.ListPage(pagination.Page{Size: 2, Cursor: cursor}))
		if err != nil {
			t.Fatalf("ListTodos(page=%d) error = %v", pageNumber, err)
		}
		for _, todo := range page {
			paged = append(paged, todo.Title)
		}
		if len(page) > 0 {
			cursor = next
		}
	}

	if len(paged) != total {
		t.Fatalf("paged through %d rows, want %d (duplicated or skipped)", len(paged), total)
	}
	for i, want := range titles {
		if paged[i] != want {
			t.Fatalf("paged = %v, want creation order %v", paged, titles)
		}
	}
}

// A caller-supplied sort key wins, and id breaks ties so equal keys still page
// deterministically.
func TestTodoRepoListOrderByTiesBrokenByID(t *testing.T) {
	ctx := context.Background()
	repo, _ := newTestRepo(t)

	// Every row shares one title, so the requested sort key cannot order them.
	var ids []uuid.UUID
	for range 4 {
		created, err := createStoredTodo(ctx, repo, "projects/default", &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: "same"})
		if err != nil {
			t.Fatalf("CreateTodo() error = %v", err)
		}
		ids = append(ids, created.ID)
	}

	got, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), biz.ListOrderBy(ordering.OrderBy{Fields: []ordering.Field{{Path: "title"}}}),
		biz.ListPage(pagination.Page{Size: 10}),
	)
	if err != nil {
		t.Fatalf("ListTodos() error = %v", err)
	}
	if len(got) != len(ids) {
		t.Fatalf("ListTodos() len = %d, want %d", len(got), len(ids))
	}
	for i, want := range ids {
		if got[i].ID != want {
			t.Fatalf("row %d id = %v, want %v (ties must fall back to id)", i, got[i].ID, want)
		}
	}
}

func TestTodoRepoListOrderByDesc(t *testing.T) {
	ctx := context.Background()
	repo, _ := newTestRepo(t)

	for _, title := range []string{"alpha", "beta", "gamma"} {
		if _, err := createStoredTodo(ctx, repo, "projects/default", &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: title}); err != nil {
			t.Fatalf("CreateTodo(%q) error = %v", title, err)
		}
	}

	todos, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), biz.ListOrderBy(ordering.OrderBy{
		Fields: []ordering.Field{{Path: "title", Desc: true}},
	}),
		biz.ListPage(pagination.Page{Size: 10}),
	)
	if err != nil {
		t.Fatalf("ListTodos(order desc) error = %v", err)
	}
	if len(todos) != 3 {
		t.Fatalf("ListTodos(order desc) len = %d, want 3", len(todos))
	}
	if todos[0].Title != "gamma" || todos[2].Title != "alpha" {
		t.Fatalf("ListTodos(order desc) = %q..%q, want gamma..alpha", todos[0].Title, todos[2].Title)
	}
}

type filterRequest string

func (f filterRequest) GetFilter() string { return string(f) }
func parseFilter(t *testing.T, value string) filtering.Filter {
	t.Helper()
	d, err := filtering.NewDeclarations(filtering.DeclareStandardFunctions(),
		filtering.DeclareIdent("id", filtering.TypeString), filtering.DeclareIdent("title", filtering.TypeString),
		filtering.DeclareIdent("content", filtering.TypeString), filtering.DeclareIdent("completed", filtering.TypeBool),
		filtering.DeclareIdent("created_at", filtering.TypeTimestamp), filtering.DeclareIdent("updated_at", filtering.TypeTimestamp))
	if err != nil {
		t.Fatal(err)
	}
	f, err := filtering.ParseFilter(filterRequest(value), d)
	if err != nil {
		t.Fatal(err)
	}
	return f
}
func TestTodoFiltersAgreeWithLiveMatching(t *testing.T) {
	repo, db := newTestRepo(t)
	ctx := context.Background()
	var all []*biz.Todo
	for _, value := range []*biz.Todo{{Title: "fix bug", Content: "docs", Completed: true},
		{Title: "Fix Bug", Content: "private"},
		{Title: "100%_done", Content: "100%_done"},
		{Title: "x' OR 1=1 --", Completed: true},
	} {
		created, err := createStoredTodo(ctx, repo, "projects/default", value)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, created)
	}
	stamp := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := db.Model(&todoRecord{}).Where("id = ?", all[0].ID).Update("created_at", stamp).Error; err != nil {
		t.Fatal(err)
	}
	all[0].CreatedAt = stamp
	for _, query := range []string{
		"", `completed`, `NOT completed`, `title:"fix" AND completed`, `title:"Fix" OR content="docs"`,
		`NOT (title="Fix Bug" OR completed)`, `title:"%_"`, `title="x' OR 1=1 --"`,
		`title=content`, `title>="fix"`, `created_at>="2026-01-02T00:00:00Z"`, `created_at<"2026-01-02T00:00:00Z"`,
	} {
		t.Run(query, func(t *testing.T) {
			filter := parseFilter(t, query)
			predicate, err := filterexpr.Compile(filter, map[string]string{"title": "string", "content": "string", "completed": "bool", "created_at": "time", "updated_at": "time", "project": "string"})
			if err != nil {
				t.Fatal(err)
			}
			rows, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), biz.ListFilter(filter), biz.ListPage(pagination.Page{Size: 100}))
			if err != nil {
				t.Fatal(err)
			}
			want := 0
			for _, todo := range all {
				if predicate.Matches(todoFilterValues(todo)) {
					want++
				}
			}
			if len(rows) != want {
				t.Fatalf("SQL count %d, live matcher count %d", len(rows), want)
			}
			for _, row := range rows {
				if !predicate.Matches(todoFilterValues(row)) {
					t.Fatalf("SQL returned nonmatching row %+v", row)
				}
			}
		})
	}
}
func TestTodoUpdateZeroValuesAndDelete(t *testing.T) {
	repo, _ := newTestRepo(t)
	ctx := context.Background()
	created, err := createStoredTodo(ctx, repo, "projects/default", &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: "task", Content: "clear me", Completed: true})
	if err != nil {
		t.Fatal(err)
	}
	updated, err := updateStoredTodo(ctx, repo, &biz.Todo{Status: biz.TodoStatusActive, Project: "default", ID: created.ID, Title: "task"})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Completed || updated.Content != "" {
		t.Fatalf("incorrect updated state: %+v", updated)
	}

	got, err := repo.GetTodo(ctx, &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (created.ID).String()})
	if err != nil {
		t.Fatal(err)
	}
	if got.Completed || got.Content != "" {
		t.Fatalf("zero values were not persisted: %+v", got)
	}
	if err := repo.DeleteTodo(ctx, &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (created.ID).String()}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.GetTodo(ctx, &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (created.ID).String()}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("deleted todo remains visible: %v", err)
	}

}

func testEvent(action string, before, after *biz.Todo) *biz.TodoEvent {
	return &biz.TodoEvent{ID: uuid.NewString(), Action: action, Time: time.Now(), Before: before, After: after}
}
func TestTodoEventsFilterTransitionsAndFanout(t *testing.T) {
	bus, closeBus := NewTodoEvents()
	defer closeBus()
	predicate := parseFilter(t, `NOT completed`)
	first, _ := bus.Subscribe(testProjectName("projects/default"), predicate)
	defer first.Close()
	second, _ := bus.Subscribe(testProjectName("projects/default"), predicate)
	defer second.Close()
	before := &biz.Todo{Status: biz.TodoStatusActive, Project: "default", ID: uuid.New(), Title: "task"}
	after := *before
	after.Completed = true
	event := testEvent("updated", before, &after)
	if err := bus.Deliver(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for _, watch := range []biz.TodoSubscription{first, second} {
		got, err := watch.Recv(ctx)
		if err != nil || got.ID != event.ID {
			t.Fatalf("leaving filter not broadcast: %v %v", got, err)
		}
	}
	// Neither image matches: irrelevant events must not fill the buffer.
	for i := 0; i < watchBufferSize+1; i++ {
		if err := bus.Deliver(ctx, testEvent("created", nil, &after)); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-first.Done():
		t.Fatal("irrelevant events overflowed watch")
	default:
	}
}
func TestTodoEventsOverflowAndShutdown(t *testing.T) {
	bus, closeBus := NewTodoEvents()
	watch, _ := bus.Subscribe(testProjectName("projects/default"), filtering.Filter{})
	event := testEvent("created", nil, &biz.Todo{Status: biz.TodoStatusActive, Project: "default", ID: uuid.New(), Title: "task"})
	for i := 0; i <= watchBufferSize; i++ {
		if err := bus.Deliver(context.Background(), event); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := watch.Recv(context.Background()); !errors.Is(err, biz.ErrTodoWatchOverflow) {
		t.Fatalf("overflow: %v", err)
	}
	watch.Close()
	other, _ := bus.Subscribe(testProjectName("projects/default"), filtering.Filter{})
	closeBus()
	closeBus()
	if _, err := other.Recv(context.Background()); !errors.Is(err, biz.ErrTodoWatchClosed) {
		t.Fatalf("shutdown: %v", err)
	}
	if _, err := bus.Subscribe(testProjectName("projects/default"), filtering.Filter{}); !errors.Is(err, biz.ErrTodoWatchClosed) {
		t.Fatalf("subscribe after shutdown: %v", err)
	}
}

func TestMutationReplayConflictAndExpiry(t *testing.T) {
	_, db := newTestRepo(t)
	if err := idem.Migrate(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	d := &Data{db: db}
	ctx := context.Background()
	request := idem.Request{ID: uuid.NewString(), Fingerprint: strings.Repeat("a", 64)}
	calls := 0
	create := func(ctx context.Context) (*biz.TodoChange, error) {
		repo := testTodoRepo(t, d)
		calls++
		todo, err := createStoredTodo(ctx, repo, "projects/default", &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: "once"})
		return &biz.TodoChange{After: todo}, err
	}
	first, replay, err := executeRequest(ctx, d, "created", request, create)
	if err != nil || replay {
		t.Fatalf("first: %v %v", replay, err)
	}
	second, replay, err := executeRequest(ctx, d, "created", request, create)
	if err != nil || !replay || calls != 1 || !reflect.DeepEqual(first, second) {
		t.Fatalf("replay: %+v %v %v calls=%d", second, replay, err, calls)
	}
	// Same fingerprint cannot make another operation a replay of this request.
	if _, _, err := executeRequest(ctx, d, "deleted", request, create); !errors.Is(err, idem.ErrConflict) || calls != 1 {
		t.Fatalf("cross-operation reuse: calls=%d err=%v", calls, err)
	}
	// The database must enforce uniqueness on the ID alone.
	duplicate := storedRequest{Operation: "updated", RequestID: request.ID, Fingerprint: request.Fingerprint, ExpiresAt: time.Now().Add(time.Hour)}
	if err := db.Create(&duplicate).Error; err == nil {
		t.Fatal("duplicate ID accepted for another operation")
	}
	conflict := request
	conflict.Fingerprint = strings.Repeat("b", 64)
	if _, _, err := executeRequest(ctx, d, "created", conflict, create); !errors.Is(err, idem.ErrConflict) {
		t.Fatalf("conflict: %v", err)
	}
	if err := db.Model(&storedRequest{}).Where("request_id = ?", request.ID).Update("expires_at", time.Now().Add(-time.Hour)).Error; err != nil {
		t.Fatal(err)
	}
	third, replay, err := executeRequest(ctx, d, "updated", conflict, create)
	if err != nil || replay || calls != 2 || third.After.ID == first.After.ID {
		t.Fatalf("expired request: %v %v", replay, err)
	}
	refreshed, replay, err := executeRequest(ctx, d, "updated", conflict, create)
	if err != nil || !replay || calls != 2 || !reflect.DeepEqual(third, refreshed) {
		t.Fatalf("new operation not saved after expiry: %v %v", replay, err)
	}
	if _, _, err := executeRequest(ctx, d, "created", conflict, create); !errors.Is(err, idem.ErrConflict) {
		t.Fatalf("expired owner still accepted: %v", err)
	}
	if err := idem.CleanExpired(ctx, d.DB(ctx), time.Now()); err != nil {
		t.Fatal(err)
	}
	var count int64
	db.Model(&storedRequest{}).Count(&count)
	if count != 1 {
		t.Fatalf("cleaner deleted refreshed result: %d", count)
	}
	if err := idem.CleanExpired(ctx, d.DB(ctx), time.Now().Add(25*time.Hour)); err != nil {
		t.Fatal(err)
	}
	db.Model(&storedRequest{}).Count(&count)
	if count != 0 {
		t.Fatalf("expired record retained: %d", count)
	}
}

func TestMutationRollsBackResourceAndResult(t *testing.T) {
	for _, failure := range []string{"business", "result"} {
		t.Run(failure, func(t *testing.T) {
			_, db := newTestRepo(t)
			if err := idem.Migrate(context.Background(), db); err != nil {
				t.Fatal(err)
			}
			d := &Data{db: db}
			ctx := context.Background()
			request := idem.Request{ID: uuid.NewString(), Fingerprint: strings.Repeat("a", 64)}
			failing := true
			if failure == "result" {
				if err := db.Callback().Update().Before("gorm:update").Register("test:result_failure", func(tx *gorm.DB) {
					if failing && tx.Statement.Table == "todo_mutations" {
						tx.AddError(errors.New("result storage unavailable"))
					}
				}); err != nil {
					t.Fatal(err)
				}
				defer db.Callback().Update().Remove("test:result_failure")
			}
			create := func(ctx context.Context) (*biz.TodoChange, error) {
				repo := testTodoRepo(t, d)
				todo, err := createStoredTodo(ctx, repo, "projects/default", &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: "atomic"})
				if err == nil && failing && failure == "business" {
					err = biz.ErrTodoInvalidArgument
				}
				return &biz.TodoChange{After: todo}, err
			}
			if _, _, err := executeRequest(ctx, d, "created", request, create); err == nil {
				t.Fatal("failure accepted")
			}
			for _, model := range []any{&todoRecord{}, &storedRequest{}} {
				var count int64
				if err := db.Model(model).Count(&count).Error; err != nil {
					t.Fatal(err)
				}
				if count != 0 {
					t.Fatalf("transaction left %T rows: %d", model, count)
				}
			}
			failing = false
			if _, replay, err := executeRequest(ctx, d, "created", request, create); err != nil || replay {
				t.Fatalf("retry after rollback: %v %v", replay, err)
			}
		})
	}
}

func TestMutationCleanupRechecksExpiry(t *testing.T) {
	_, db := newTestRepo(t)
	if err := idem.Migrate(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	row := storedRequest{Operation: "created", RequestID: uuid.NewString(), Fingerprint: strings.Repeat("a", 64), ExpiresAt: time.Now().Add(-time.Hour)}
	if err := db.Create(&row).Error; err != nil {
		t.Fatal(err)
	}
	// Simulate reuse after selecting the cleanup batch, before the actual DELETE.
	if err := db.Callback().Delete().Before("gorm:delete").Register("test:refresh", func(tx *gorm.DB) {
		if tx.Statement.Table == "todo_mutations" {
			tx.AddError(tx.Session(&gorm.Session{NewDB: true}).Model(&storedRequest{}).Where("id = ?", row.ID).Update("expires_at", time.Now().Add(time.Hour)).Error)
		}
	}); err != nil {
		t.Fatal(err)
	}
	defer db.Callback().Delete().Remove("test:refresh")
	if err := idem.CleanExpired(context.Background(), db, time.Now()); err != nil {
		t.Fatal(err)
	}
	var count int64
	db.Model(&storedRequest{}).Count(&count)
	if count != 1 {
		t.Fatalf("refreshed row was deleted: %d", count)
	}
}

func TestRedisClientConfiguration(t *testing.T) {
	for _, cfg := range []*conf.Data_Redis{nil, {}} {
		client, err := newRedisClient(cfg)
		if err != nil || client != nil {
			t.Fatalf("disabled Redis: %v %v", client, err)
		}
	}
	client, err := newRedisClient(&conf.Data_Redis{Addr: "rediss://user:pass@localhost:6379/2", ReadTimeout: durationpb.New(200 * time.Millisecond), WriteTimeout: durationpb.New(300 * time.Millisecond)})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	opts := client.Options()
	if opts.Addr != "localhost:6379" || opts.Username != "user" || opts.Password != "pass" || opts.DB != 2 || opts.TLSConfig == nil || opts.ReadTimeout != 200*time.Millisecond || opts.WriteTimeout != 300*time.Millisecond || !opts.ContextTimeoutEnabled {
		t.Fatal("Redis configuration not applied")
	}
	for _, cfg := range []*conf.Data_Redis{
		{Addr: "http://localhost:6379"}, {Addr: "invalid"}, {Addr: "localhost:6379", Network: "invalid"},
		{Addr: "localhost:6379", ReadTimeout: durationpb.New(-time.Second)},
		{Addr: "localhost:6379", WriteTimeout: durationpb.New(0)},
	} {
		if client, err := newRedisClient(cfg); err == nil {
			client.Close()
			t.Fatal("invalid Redis configuration accepted")
		}
	}
}

func TestRedisClientIntegration(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_REDIS_ADDR for a disposable Redis instance")
	}
	client, err := newRedisClient(&conf.Data_Redis{Addr: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	key := "kratos-layout-test:" + uuid.NewString()
	if err := client.Set(ctx, key, "shared-client", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	defer client.Del(ctx, key)
	value, err := client.Get(ctx, key).Result()
	if err != nil || value != "shared-client" {
		t.Fatalf("Redis roundtrip: %q %v", value, err)
	}
	if err := client.Del(ctx, key).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := client.Ping(ctx).Err(); !errors.Is(err, redis.ErrClosed) {
		t.Fatalf("closed client still usable: %v", err)
	}
}

// Exercise the storage contract with independent repository instances sharing Data.
func executeRequest(ctx context.Context, d *Data, action string, request idem.Request, fn func(context.Context) (*biz.TodoChange, error)) (*biz.TodoChange, bool, error) {
	var result *biz.TodoChange
	request.Operation = action
	err := d.ExecTx(ctx, func(ctx context.Context) error {
		var err error
		result, err = fn(ctx)
		return err
	}, idem.WithIdempotency(request, &result))
	replay := errors.Is(err, idem.ErrIdempotencyReplayed)
	if replay {
		err = nil
	}
	return result, replay, err
}

func TestTransactionSharedContextAndRollback(t *testing.T) {
	_, db := newTestRepo(t)
	d := &Data{db: db}
	first, second := testTodoRepo(t, d), testTodoRepo(t, d)
	ctx := context.Background()
	original, err := createStoredTodo(ctx, first, "projects/default", &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: "before"})
	if err != nil {
		t.Fatal(err)
	}
	rollback := errors.New("rollback all writes")
	err = NewTransaction(d).ExecTx(ctx, func(ctx context.Context) error {
		if d.transaction(ctx) == nil || (&Data{db: db}).transaction(ctx) != nil {
			t.Fatal("transaction context escaped its owning Data")
		}
		if err := d.ExecTx(ctx, func(context.Context) error { t.Fatal("nested transaction ran"); return nil }); !errors.Is(err, biz.ErrTodoStorageFailure) {
			t.Fatalf("nested transaction accepted: %v", err)
		}
		created, err := createStoredTodo(ctx, first, "projects/default", &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: "inside"})
		if err != nil {
			return err
		}
		if _, err := second.GetTodo(ctx, &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (created.ID).String()}); err != nil {
			return err
		}
		update := *original
		update.Title = "inside update"
		if _, err := updateStoredTodo(ctx, second, &update); err != nil {
			return err
		}
		if err := first.DeleteTodo(ctx, &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (created.ID).String()}); err != nil {
			return err
		}
		rows, _, err := biz.NewUsecase(second, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"))
		if err != nil {
			return err
		}
		if len(rows) != 1 || rows[0].Title != "inside update" {
			t.Fatalf("transaction reads escaped: %v", rows)
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatalf("callback error lost: %v", err)
	}
	rows, _, err := biz.NewUsecase(first, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"))
	if err != nil || len(rows) != 1 || rows[0].Title != "before" {
		t.Fatalf("rollback failed: %v %v", rows, err)
	}

}

func TestRedisRequestStoreIntegration(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_REDIS_ADDR for a disposable Redis instance")
	}
	client, err := newRedisClient(&conf.Data_Redis{Addr: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	prefix := "test:requests:" + uuid.NewString() + ":"
	store := idem.NewRequestStore(client, idem.WithPrefix(prefix))
	ctx := context.Background()
	record := &idem.Record{RequestID: uuid.NewString(), Operation: "create", Fingerprint: "same", Owner: uuid.NewString(), State: "PROCESSING"}
	key := prefix + record.RequestID
	defer client.Del(ctx, key)
	// A custom prefix isolates identical request IDs from the default namespace.
	defaultStore := idem.NewRequestStore(client)
	defaultKey := "idem:requests:" + record.RequestID
	defer client.Del(ctx, defaultKey)
	if _, fresh, err := defaultStore.Claim(ctx, record); err != nil || !fresh {
		t.Fatalf("default prefix claim: %v", err)
	}
	if client.Exists(ctx, defaultKey).Val() != 1 {
		t.Fatal("default prefix not used")
	}

	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, fresh, err := store.Claim(ctx, record)
			if err != nil {
				t.Error(err)
			}
			if fresh {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("claim winners: %d", wins.Load())
	}
	ttl := client.PTTL(ctx, key).Val()
	if ttl < 23*time.Hour || ttl > 24*time.Hour {
		t.Fatalf("retention: %v", ttl)
	}
	record.State = "SUCCEEDED"
	record.Response = []byte{0, 1, 2, 255}
	if err := store.Finish(ctx, record); err != nil {
		t.Fatal(err)
	}
	stored, fresh, err := store.Claim(ctx, record)
	if err != nil || fresh || !reflect.DeepEqual(stored.Response, record.Response) {
		t.Fatalf("binary replay: %+v %v", stored, err)
	}
	// Explicit expiry represents the end of the retention window, not a lease.
	if err := client.PExpire(ctx, key, 0).Err(); err != nil {
		t.Fatal(err)
	}
	replacement := *record
	replacement.Owner = uuid.NewString()
	replacement.State = "PROCESSING"
	replacement.Response = nil
	if _, fresh, err := store.Claim(ctx, &replacement); err != nil || !fresh {
		t.Fatalf("expired claim: %v", err)
	}
	if err := store.Finish(ctx, record); err == nil {
		t.Fatal("stale owner overwrote new request")
	}
	replacement.State = "UNKNOWN"
	if err := store.Finish(ctx, &replacement); err != nil {
		t.Fatal(err)
	}
	stored, fresh, err = store.Claim(ctx, &replacement)
	if err != nil || fresh || stored.State != "UNKNOWN" {
		t.Fatalf("unknown was retried: %+v %v", stored, err)
	}
	if err := store.Finish(ctx, &replacement); err == nil {
		t.Fatal("terminal record overwritten")
	}
}

// Helpers expose the filled DO for assertions while exercising error-only writes.
func createStoredTodo(ctx context.Context, repo biz.TodoRepo, parent string, todo *biz.Todo) (*biz.Todo, error) {
	todo.Project = testProjectName(parent).Project
	todo.Status = biz.TodoStatusActive
	err := repo.CreateTodo(ctx, todo)
	return todo, err
}
func updateStoredTodo(ctx context.Context, repo biz.TodoRepo, todo *biz.Todo) (*biz.Todo, error) {
	err := repo.UpdateTodo(ctx, todo, []string{"title", "content", "completed"})
	return todo, err
}

func TestTodoParentIsolationAndSelectedFields(t *testing.T) {
	repo, _ := newTestRepo(t)
	ctx := context.Background()
	a := &biz.Todo{Status: biz.TodoStatusActive, Project: "alpha", Title: "original", Content: "clear", Completed: true}
	if err := repo.CreateTodo(ctx, a); err != nil {
		t.Fatal(err)
	}
	b := &biz.Todo{Status: biz.TodoStatusActive, Project: "beta", Title: "other"}
	if err := repo.CreateTodo(ctx, b); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.GetTodo(ctx, &v1.TodoName{Project: testProjectName("projects/beta").Project, Todo: (a.ID).String()}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("cross-parent get: %v", err)
	}
	wrong := *a
	wrong.Project = "beta"
	if err := repo.UpdateTodo(ctx, &wrong, []string{"title"}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("cross-parent update: %v", err)
	}
	if err := repo.DeleteTodo(ctx, &v1.TodoName{Project: testProjectName("projects/beta").Project, Todo: (a.ID).String()}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("cross-parent delete: %v", err)
	}
	rows, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/alpha"))
	if err != nil || len(rows) != 1 || rows[0].ID != a.ID {
		t.Fatalf("parent list: %v %v", rows, err)
	}
	for _, fields := range [][]string{nil, {}} {
		patch := &biz.Todo{Status: biz.TodoStatusActive, Project: a.Project, ID: a.ID, Title: "ignored"}
		if err := repo.UpdateTodo(ctx, patch, fields); err != nil {
			t.Fatal(err)
		}
		if patch.Title != "ignored" {
			t.Fatalf("empty fields mutated state: %+v", patch)
		}
	}
	patch := &biz.Todo{Status: biz.TodoStatusActive, Project: a.Project, ID: a.ID, Title: "ignored"}
	if err := repo.UpdateTodo(ctx, patch, []string{"content", "completed"}); err != nil {
		t.Fatal(err)
	}
	if patch.Title != "ignored" || patch.Content != "" || patch.Completed {
		t.Fatalf("selected zero values: %+v", patch)
	}
	if _, _, err := repo.ListTodos(ctx, biz.ListFilter(parseFilter(t, `id="`+a.ID.String()+`"`))); err != nil {
		t.Fatal(err)
	}

}

func TestTodoWatchParentIsolation(t *testing.T) {
	bus, closeBus := NewTodoEvents()
	defer closeBus()
	alpha, err := bus.Subscribe(testProjectName("projects/alpha"), filtering.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	beta, err := bus.Subscribe(testProjectName("projects/beta"), filtering.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	event := &biz.TodoEvent{ID: "event", After: &biz.Todo{Status: biz.TodoStatusActive, Project: "alpha", ID: uuid.New()}}
	if err := bus.Deliver(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if got, err := alpha.Recv(ctx); err != nil || got != event {
		t.Fatalf("matching watch: %v %v", got, err)
	}
	ctx, cancelBeta := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancelBeta()
	if _, err := beta.Recv(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cross-parent watch: %v", err)
	}
}

type mutationPublisher struct {
	count   int
	deleted *biz.Todo
}

func (p *mutationPublisher) TodoCreated(context.Context, *biz.Todo) error { p.count++; return nil }
func (p *mutationPublisher) TodoUpdated(context.Context, *biz.TodoChange) error {
	p.count++
	return nil
}
func (p *mutationPublisher) TodoDeleted(_ context.Context, todo *biz.Todo) error {
	p.deleted = todo
	p.count++
	return nil
}

func TestTodoSQLReplayParentAndNoop(t *testing.T) {
	_, db := newTestRepo(t)
	if err := idem.Migrate(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	d := &Data{db: db}
	pub := &mutationPublisher{}
	uc := biz.NewUsecase(testTodoRepo(t, d), nil, pub, NewTransaction(d), nil, slog.Default())
	ctx := context.Background()
	option := idem.WithRequest(idem.Request{Operation: "create", ID: uuid.NewString(), Fingerprint: "same-input"})
	original := &biz.Todo{Status: biz.TodoStatusActive, Title: "original"}
	if err := uc.CreateTodo(ctx, testProjectName("projects/alpha"), original, option); err != nil {
		t.Fatal(err)
	}
	replay := &biz.Todo{Status: biz.TodoStatusActive, Title: "original"}
	if err := uc.CreateTodo(ctx, testProjectName("projects/alpha"), replay, option); err != nil || !reflect.DeepEqual(replay, original) {
		t.Fatalf("replay: %v %v", replay, err)
	}
	wrong := &biz.Todo{Status: biz.TodoStatusActive, Title: "original"}
	if err := uc.CreateTodo(ctx, testProjectName("projects/beta"), wrong, option); !errors.Is(err, idem.ErrConflict) {
		t.Fatalf("cross-parent replay: %v", err)
	}
	if wrong.ID != uuid.Nil || wrong.Project != "" {
		t.Fatal("failed write filled caller object")
	}
	for _, fields := range [][]string{nil, {}} {
		key := idem.WithRequest(idem.Request{Operation: "update", ID: uuid.NewString(), Fingerprint: "noop"})
		patch := &biz.Todo{Status: biz.TodoStatusActive, Project: original.Project, ID: original.ID, Title: "ignored"}
		if err := uc.UpdateTodo(ctx, patch, fields, key); err != nil || !reflect.DeepEqual(patch, original) {
			t.Fatalf("no-op: %v %v", patch, err)
		}
		if err := uc.UpdateTodo(ctx, patch, fields, key); err != nil {
			t.Fatalf("no-op replay: %v", err)
		}
	}
	if pub.count != 1 {
		t.Fatalf("unexpected publications: %d", pub.count)
	}
	missing := &biz.Todo{Status: biz.TodoStatusActive, Project: original.Project, ID: uuid.New()}
	if err := uc.UpdateTodo(ctx, missing, nil); !kratoserrors.IsNotFound(err) {
		t.Fatalf("missing no-op: %v", err)
	}
	request := idem.Request{ID: uuid.NewString(), Operation: "delete", Fingerprint: "delete-original"}
	name := &v1.TodoName{Project: "alpha", Todo: original.ID.String()}
	for range 2 {
		if err := uc.DeleteTodo(ctx, name, idem.WithRequest(request)); err != nil {
			t.Fatal(err)
		}
	}
	if pub.count != 2 {
		t.Fatalf("delete replay published again: %d", pub.count)
	}
	var record storedRequest
	if err := db.Where("request_id = ?", request.ID).Take(&record).Error; err != nil {
		t.Fatal(err)
	}
	if string(record.Result) != `{"version":1}` {
		t.Fatalf("delete saved business snapshots: %s", record.Result)
	}

}

func TestTodoCompositeCursorPagination(t *testing.T) {
	repo, db := newTestRepo(t)
	ctx := context.Background()
	stamp := time.Date(2026, 1, 1, 0, 0, 0, 123456000, time.UTC)
	for i, title := range []string{"b", "a", "b", "c", "a", "b", "c"} {
		todo := &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: title}
		if err := repo.CreateTodo(ctx, todo); err != nil {
			t.Fatal(err)
		}
		if err := db.Model(&todoRecord{}).Where("id = ?", todo.ID).Updates(map[string]any{"created_at": stamp.Add(time.Duration(i%2) * time.Second), "updated_at": stamp.Add(time.Duration(i%3) * time.Second)}).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Callback().Query().After("gorm:query").Register("test:no_offset", func(tx *gorm.DB) {
		if strings.Contains(strings.ToUpper(tx.Statement.SQL.String()), "OFFSET") {
			t.Error("cursor query contains OFFSET")
		}
	}); err != nil {
		t.Fatal(err)
	}
	for _, fields := range [][]ordering.Field{
		nil, {{Path: "id", Desc: true}}, {{Path: "title"}}, {{Path: "title", Desc: true}},
		{{Path: "created_at"}}, {{Path: "updated_at", Desc: true}},
		{{Path: "title", Desc: true}, {Path: "created_at"}},
		{{Path: "created_at"}, {Path: "updated_at", Desc: true}, {Path: "title"}},
	} {
		order := ordering.OrderBy{Fields: fields}
		want, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), biz.ListOrderBy(order), biz.ListPage(pagination.Page{Size: 100}))
		if err != nil {
			t.Fatal(err)
		}
		var cursor *pagination.Cursor
		var got []uuid.UUID
		for range 10 {
			page, next, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), biz.ListOrderBy(order), biz.ListPage(pagination.Page{Size: 2, Cursor: cursor}))
			if err != nil {
				t.Fatal(err)
			}
			if len(page) == 0 {
				break
			}
			for _, row := range page {
				got = append(got, row.ID)
			}
			cursor = next
			if cursor.IsZero() {
				break
			}
		}
		var expected []uuid.UUID
		for _, row := range want {
			expected = append(expected, row.ID)
		}
		if !reflect.DeepEqual(got, expected) {
			t.Fatalf("order %+v: got %v want %v", fields, got, expected)
		}
	}
	for _, tc := range []struct {
		order  ordering.OrderBy
		cursor []string
	}{
		{ordering.OrderBy{}, []string{"bad-uuid"}},
		{ordering.OrderBy{}, []string{uuid.NewString(), "extra"}},
		{ordering.OrderBy{Fields: []ordering.Field{{Path: "created_at"}}}, []string{"bad-time", uuid.NewString()}},
		{ordering.OrderBy{Fields: []ordering.Field{{Path: "title"}, {Path: "title"}}}, nil},
	} {
		if _, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), biz.ListOrderBy(tc.order), biz.ListPage(pagination.Page{Size: pagination.DefaultPageSize, Cursor: pagination.NewCursor(tc.cursor...)})); !kratoserrors.IsBadRequest(err) {
			t.Fatalf("bad cursor/order accepted: %+v %v", tc, err)
		}
	}
}

func TestTodoCursorSurvivesAnchorDeletion(t *testing.T) {
	repo, _ := newTestRepo(t)
	ctx := context.Background()
	for _, title := range []string{"a", "b", "c", "d"} {
		if err := repo.CreateTodo(ctx, &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: title}); err != nil {
			t.Fatal(err)
		}
	}
	order := ordering.OrderBy{Fields: []ordering.Field{{Path: "title"}}}
	first, cursor, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), biz.ListOrderBy(order), biz.ListPage(pagination.Page{Size: 2}))
	if err != nil {
		t.Fatal(err)
	}
	// Remove both an earlier row and the anchor, then insert before the boundary.
	for _, row := range first {
		if err := repo.DeleteTodo(ctx, &v1.TodoName{Project: row.Project, Todo: (row.ID).String()}); err != nil {
			t.Fatal(err)
		}
	}
	if err := repo.CreateTodo(ctx, &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: "aa"}); err != nil {
		t.Fatal(err)
	}
	second, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), biz.ListOrderBy(order), biz.ListPage(pagination.Page{Size: 2, Cursor: cursor}))
	if err != nil || len(second) != 2 || second[0].Title != "c" || second[1].Title != "d" {
		t.Fatalf("after deleted anchor: %v %v", second, err)
	}
}

func testProjectName(value string) *v1.ProjectName {
	name, err := v1.ParseProjectName(value)
	if err != nil {
		panic(err)
	}
	return name
}

func TestTodoCrossProjectCursor(t *testing.T) {
	repo, db := newTestRepo(t)
	ctx := context.Background()
	// IDs deliberately run opposite to parent order.
	rows := []todoRecord{
		{Project: "alpha", ID: uuid.MustParse("ffffffff-ffff-4fff-8fff-ffffffffffff"), Title: "keep", Status: biz.TodoStatusActive},
		{Project: "beta", ID: uuid.MustParse("00000000-0000-4000-8000-000000000001"), Title: "keep", Status: biz.TodoStatusActive},
		{Project: "beta", ID: uuid.MustParse("00000000-0000-4000-8000-000000000002"), Title: "other", Status: biz.TodoStatusDeleted},
	}
	if err := db.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	parent := &v1.ProjectName{Project: "-"}
	filtered, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, parent, biz.ListFilter(parseFilter(t, "title=\"missing\"")))
	if err != nil || len(filtered) != 0 {
		t.Fatalf("cross-project filtering: %v %v", filtered, err)
	}
	first, cursor, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, parent, biz.ListPage(pagination.Page{Size: 1}))
	if err != nil || len(first) != 1 || first[0].Project != "alpha" {
		t.Fatalf("%v %v", first, err)
	}
	if err := repo.DeleteTodo(ctx, &v1.TodoName{Project: "alpha", Todo: first[0].ID.String()}); err != nil {
		t.Fatal(err)
	}
	second, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, parent, biz.ListPage(pagination.Page{Size: 10, Cursor: cursor}))
	if err != nil || len(second) != 1 || second[0].Project != "beta" {
		t.Fatalf("%v %v", second, err)
	}
	if _, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, parent, biz.ListOrderBy(ordering.OrderBy{Fields: []ordering.Field{{Path: "id"}}})); err == nil {
		t.Fatal("cross-project order accepted")
	}
	for _, values := range [][]string{{"only-id"}, {"projects/alpha", "bad"}} {
		if _, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, parent, biz.ListPage(pagination.Page{Size: pagination.DefaultPageSize, Cursor: pagination.NewCursor(values...)})); err == nil {
			t.Fatalf("cursor accepted: %v", values)
		}
	}
}

func TestTodoFilterRejectsUnknownStorageField(t *testing.T) {
	repo, _ := newTestRepo(t)
	declarations, err := filtering.NewDeclarations(filtering.DeclareStandardFunctions(), filtering.DeclareIdent("private_field", filtering.TypeString))
	if err != nil {
		t.Fatal(err)
	}
	filter, err := filtering.ParseFilter(filterRequest("private_field=\"value\""), declarations)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(context.Background(), testProjectName("projects/default"), biz.ListFilter(filter)); !kratoserrors.IsBadRequest(err) {
		t.Fatalf("unsupported filter was not rejected: %v", err)
	}
	bus, closeBus := NewTodoEvents()
	defer closeBus()
	if _, err := bus.Subscribe(testProjectName("projects/default"), filter); !kratoserrors.IsBadRequest(err) {
		t.Fatalf("unsupported watch filter was not rejected: %v", err)
	}
}

func TestTodoUsecaseSoftDeleteAndPurge(t *testing.T) {
	_, db := newTestRepo(t)
	d := &Data{db: db}
	repo := testTodoRepo(t, d)
	ctx := context.Background()
	todo, err := createStoredTodo(ctx, repo, "projects/default", &biz.Todo{Status: biz.TodoStatusActive, Title: "retain"})
	if err != nil {
		t.Fatal(err)
	}
	name := &v1.TodoName{Project: "default", Todo: todo.ID.String()}
	pub := &mutationPublisher{}
	uc := biz.NewUsecase(repo, nil, pub, NewTransaction(d), nil, slog.Default())
	if err := uc.DeleteTodo(ctx, name); err != nil {
		t.Fatal(err)
	}
	var stored todoRecord
	if err := db.Where("id = ?", todo.ID).Take(&stored).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Status != biz.TodoStatusDeleted || pub.deleted == nil || pub.deleted.Status != biz.TodoStatusActive || !pub.deleted.UpdatedAt.Equal(todo.UpdatedAt) {
		t.Fatalf("soft delete/event mismatch: row=%+v event=%+v", stored, pub.deleted)
	}
	if _, err := uc.GetTodo(ctx, name); !errors.Is(err, biz.ErrTodoNotFound) {
		t.Fatalf("soft deleted row visible: %v", err)
	}
	if err := uc.DeleteTodo(ctx, name); !errors.Is(err, biz.ErrTodoNotFound) {
		t.Fatalf("repeat delete: %v", err)
	}
	deleted := *pub.deleted
	deleted.Status = biz.TodoStatusDeleted
	if err := repo.UpdateTodo(ctx, &deleted, []string{"status"}); err != nil {
		t.Fatalf("deleted record mutable: %v", err)
	}
	if err := repo.DeleteTodo(ctx, &v1.TodoName{Project: "other", Todo: name.Todo}); !errors.Is(err, biz.ErrTodoNotFound) {
		t.Fatalf("cross-parent purge: %v", err)
	}
	if err := repo.DeleteTodo(ctx, name); err != nil {
		t.Fatal(err)
	}
	if err := db.Where("id = ?", todo.ID).Take(&stored).Error; !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("purged row retained: %v", err)
	}
}

func TestTodoParentFilterConjunction(t *testing.T) {
	repo, _ := newTestRepo(t)
	ctx := context.Background()
	for _, parent := range []string{"projects/alpha", "projects/beta"} {
		if _, err := createStoredTodo(ctx, repo, parent, &biz.Todo{Status: biz.TodoStatusActive, Title: "match"}); err != nil {
			t.Fatal(err)
		}
	}
	filter := parseFilter(t, `title="match" OR NOT completed`)
	original := proto.Clone(filter.CheckedExpr)
	uc := biz.NewUsecase(repo, nil, nil, nil, nil, nil)
	for _, parent := range []string{"projects/alpha", "projects/beta"} {
		rows, _, err := uc.ListTodos(ctx, testProjectName(parent), biz.ListFilter(filter))
		if err != nil || len(rows) != 1 || rows[0].Project != testProjectName(parent).Project {
			t.Fatalf("scope escaped OR filter: rows=%+v err=%v", rows, err)
		}
	}
	if !proto.Equal(original, filter.CheckedExpr) {
		t.Fatal("scope merge mutated caller filter")
	}
	// A conflicting existing constraint must yield no rows, never override scope.
	scoped, err := filterexpr.WithStringEquals(filter, "project", "beta")
	if err != nil {
		t.Fatal(err)
	}
	rows, _, err := uc.ListTodos(ctx, testProjectName("projects/alpha"), biz.ListFilter(scoped))
	if err != nil || len(rows) != 0 {
		t.Fatalf("conflicting scope: %v %v", rows, err)
	}
}

// A failed commit must override a replay and must not expose the staged result.
type failingCommitPool struct{ *stdsql.DB }
type failingCommitTx struct{ *stdsql.Tx }

func (p failingCommitPool) BeginTx(ctx context.Context, options *stdsql.TxOptions) (gorm.ConnPool, error) {
	tx, err := p.DB.BeginTx(ctx, options)
	if err != nil {
		return nil, err
	}
	return &failingCommitTx{tx}, nil
}
func (t failingCommitTx) Commit() error {
	_ = t.Tx.Rollback()
	return errors.New("test commit failure")
}

func TestOptionalIdempotentTransaction(t *testing.T) {
	_, db := newTestRepo(t)
	d := &Data{db: db}
	ctx := context.Background()
	calls := 0
	plain := func(context.Context) error { calls++; return nil }
	if err := d.ExecTx(ctx, plain); err != nil {
		t.Fatal(err)
	}
	if err := d.ExecTx(ctx, plain, idem.WithIdempotency(idem.Request{}, nil)); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || db.Migrator().HasTable(&storedRequest{}) {
		t.Fatal("ordinary transaction initialized idempotency")
	}
	request := idem.Request{ID: uuid.NewString(), Operation: "test", Fingerprint: "input"}
	var result string
	if err := d.ExecTx(ctx, plain, idem.WithIdempotency(request, &result)); err == nil || calls != 2 {
		t.Fatalf("missing table silently bypassed: %v", err)
	}
	if err := idem.Migrate(ctx, d.DB(ctx)); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []any{"not a pointer", (*string)(nil)} {
		if err := d.ExecTx(ctx, plain, idem.WithIdempotency(request, bad)); !errors.Is(err, idem.ErrInvalidArgument) {
			t.Fatalf("invalid result: %v", err)
		}
	}
	if err := d.ExecTx(ctx, plain, idem.WithIdempotency(idem.Request{ID: request.ID}, nil)); !errors.Is(err, idem.ErrInvalidArgument) {
		t.Fatalf("incomplete identity: %v", err)
	}
	if calls != 2 {
		t.Fatal("invalid options executed callback")
	}
	if err := d.ExecTx(ctx, func(ctx context.Context) error {
		calls++
		if d.transaction(ctx) == nil {
			t.Fatal("missing transaction context")
		}
		result = "original"
		return nil
	}, idem.WithIdempotency(request, &result)); err != nil {
		t.Fatal(err)
	}
	result = "unchanged"
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	previous := db.Statement.ConnPool
	db.Statement.ConnPool = failingCommitPool{sqlDB}
	err = d.ExecTx(ctx, plain, idem.WithIdempotency(request, &result))
	db.Statement.ConnPool = previous
	if err == nil || errors.Is(err, idem.ErrIdempotencyReplayed) || result != "unchanged" {
		t.Fatalf("failed commit exposed replay: result=%q err=%v", result, err)
	}
	err = d.ExecTx(ctx, plain, idem.WithIdempotency(request, &result))
	if !errors.Is(err, idem.ErrIdempotencyReplayed) || result != "original" || calls != 3 {
		t.Fatalf("replay: result=%q calls=%d err=%v", result, calls, err)
	}
	// This marker is reserved for ExecTx itself, not business callback errors.
	err = d.ExecTx(ctx, func(context.Context) error { return idem.ErrIdempotencyReplayed })
	if err == nil || errors.Is(err, idem.ErrIdempotencyReplayed) {
		t.Fatalf("callback forged successful replay: %v", err)
	}
}

// storedRequest inspects the persisted contract without exposing the package model.
type storedRequest struct {
	ID          uint64
	Operation   string
	RequestID   string
	Fingerprint string
	Result      []byte
	CreatedAt   time.Time
	ExpiresAt   time.Time
}

func (storedRequest) TableName() string { return "todo_mutations" }

// storageTestServer is hosted only by tests; the template is an outbound client.
type storageTestServer struct {
	addr      string
	linkCalls atomic.Int32
	storagev1.UnimplementedStorageServiceServer
	mu       sync.Mutex
	objects  map[string][]byte
	canceled chan struct{}
}

func (s *storageTestServer) CreateObject(stream storagev1.StorageService_CreateObjectServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	metadata := first.GetMetadata()
	if metadata == nil || metadata.Parent != "projects/default" {
		return status.Error(codes.InvalidArgument, "bad metadata")
	}
	if metadata.Filename == "denied" {
		return status.Error(codes.PermissionDenied, "secret upstream text")
	}
	var content []byte
	for {
		part, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if part.GetMetadata() != nil || len(part.GetContent()) > storageChunkSize {
			return status.Error(codes.InvalidArgument, "bad frame")
		}
		content = append(content, part.GetContent()...)
	}
	name := "projects/default/objects/" + metadata.Filename
	s.mu.Lock()
	s.objects[name] = content
	s.mu.Unlock()
	return stream.SendAndClose(&storagev1.Object{Name: name})
}

func (s *storageTestServer) GetObject(req *storagev1.GetObjectRequest, stream storagev1.StorageService_GetObjectServer) error {
	if req.Name == "blocked" {
		if err := stream.Send(&storagev1.GetObjectResponse{Content: []byte("x")}); err != nil {
			return err
		}
		<-stream.Context().Done()
		select {
		case s.canceled <- struct{}{}:
		default:
		}
		return stream.Context().Err()
	}
	s.mu.Lock()
	data, ok := s.objects[req.Name]
	s.mu.Unlock()
	if !ok {
		return status.Error(codes.NotFound, "secret upstream text")
	}
	for len(data) > 0 {
		n := min(len(data), storageChunkSize)
		if err := stream.Send(&storagev1.GetObjectResponse{Content: data[:n]}); err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}
func (s *storageTestServer) GetObjectUrl(ctx context.Context, req *storagev1.GetObjectUrlRequest) (*storagev1.GetObjectUrlResponse, error) {
	s.linkCalls.Add(1)
	if req.Name == "trace" {
		md, _ := metadata.FromIncomingContext(ctx)
		return &storagev1.GetObjectUrlResponse{Uri: strings.Join(md.Get("traceparent"), "")}, nil
	}
	if req.Name == "blocked" {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if req.Name == "failure" {
		return nil, status.Error(codes.Internal, "secret upstream text")
	}
	return &storagev1.GetObjectUrlResponse{Uri: "https://example.test/" + req.Name}, nil
}

func newStorageTestClient(t *testing.T) (biz.Storager, *storageTestServer, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	implementation := &storageTestServer{addr: listener.Addr().String(), objects: make(map[string][]byte), canceled: make(chan struct{}, 4)}
	storagev1.RegisterStorageServiceServer(server, implementation)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	client, cleanup, err := NewStorage(&conf.Service{Storage: &conf.Service_Storage{
		Addr: listener.Addr().String(), Insecure: true,
		Timeout: durationpb.New(100 * time.Millisecond), TransferTimeout: durationpb.New(2 * time.Second),
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	return client, implementation, cleanup
}

func TestStorageStreamingRoundTrip(t *testing.T) {
	client, _, cleanup := newStorageTestClient(t)
	ctx := context.Background()
	// Several megabytes exceed a unary frame and exercise multiple chunks.
	for _, content := range [][]byte{nil, bytes.Repeat([]byte("stream"), 900000)} {
		filename := "large"
		if len(content) == 0 {
			filename = "empty"
		}
		name, err := client.Upload(ctx, filename, bytes.NewReader(content))
		if err != nil {
			t.Fatal(err)
		}
		reader, err := client.Download(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		actual, err := io.ReadAll(reader)
		reader.Close()
		if err != nil || !bytes.Equal(actual, content) {
			t.Fatalf("round trip: size=%d err=%v", len(actual), err)
		}
		link, err := client.GenLink(ctx, name)
		if err != nil || link != "https://example.test/"+name {
			t.Fatalf("link=%s err=%v", link, err)
		}
	}
	if _, err := client.Download(ctx, "missing"); !errors.Is(err, biz.ErrStorageNotFound) {
		t.Fatalf("download error: %v", err)
	}
	if _, err := client.Upload(ctx, "denied", bytes.NewReader(bytes.Repeat([]byte("x"), storageChunkSize*2))); !errors.Is(err, biz.ErrStoragePermissionDenied) {
		t.Fatalf("upload error: %v", err)
	}
	if _, err := client.GenLink(ctx, "failure"); !errors.Is(err, biz.ErrStorageFailure) || strings.Contains(err.Error(), "secret") {
		t.Fatalf("upstream details leaked: %v", err)
	}
	cleanup()
	if client.(*storage).conn.GetState() != connectivity.Shutdown {
		t.Fatal("cleanup did not close connection")
	}
	if _, err := client.GenLink(ctx, "closed"); err == nil {
		t.Fatalf("connection remained open: %v", err)
	}
}

func TestStorageCancellationAndTimeout(t *testing.T) {
	client, server, _ := newStorageTestClient(t)
	ctx := context.Background()
	if _, err := client.GenLink(ctx, "blocked"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unary deadline: %v", err)
	}
	reader, err := client.Download(ctx, "blocked")
	if err != nil {
		t.Fatal(err)
	}
	first := make([]byte, 1)
	if _, err := io.ReadFull(reader, first); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { _, err := reader.Read(first); result <- err }()
	reader.Close()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) && !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("Close did not cancel: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close blocked behind Read")
	}
	select {
	case <-server.canceled:
	case <-time.After(time.Second):
		t.Fatal("server did not observe cancellation")
	}
	shortCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	reader, err = client.Download(shortCtx, "blocked")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err := io.ReadFull(reader, first); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Read(first); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("download caller deadline: %v", err)
	}

	// The configured transfer timeout also covers reads after Download returns.
	configured := client.(*storage)
	configured.transferTimeout = 100 * time.Millisecond
	reader, err = client.Download(ctx, "blocked")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err := io.ReadFull(reader, first); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Read(first); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("configured transfer deadline: %v", err)
	}
	canceled, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if _, err := client.Upload(canceled, "canceled", bytes.NewReader([]byte("data"))); !errors.Is(err, context.Canceled) {
		t.Fatalf("upload cancellation: %v", err)
	}
}

type failingStorageReader struct{ err error }

func (r failingStorageReader) Read(p []byte) (int, error) { return copy(p, []byte("partial")), r.err }

func TestStorageDisabledConfigurationAndReadFailure(t *testing.T) {
	disabled, cleanup, err := NewStorage(nil)
	if err != nil {
		t.Fatal(err)
	}
	cleanup()
	if _, err := disabled.Upload(context.Background(), "file", strings.NewReader("x")); !errors.Is(err, biz.ErrStorageUnavailable) {
		t.Fatal(err)
	}
	if _, err := disabled.Download(context.Background(), "name"); !errors.Is(err, biz.ErrStorageUnavailable) {
		t.Fatal(err)
	}
	if _, err := disabled.GenLink(context.Background(), "name"); !errors.Is(err, biz.ErrStorageUnavailable) {
		t.Fatal(err)
	}
	for _, cfg := range []*conf.Service_Storage{
		{Addr: "localhost:9001", Timeout: durationpb.New(-time.Second)},
		{Addr: "localhost:9001", TransferTimeout: durationpb.New(0)},
	} {
		if _, _, err := NewStorage(&conf.Service{Storage: cfg}); err == nil {
			t.Fatal("invalid timeout accepted")
		}
	}
	client, server, _ := newStorageTestClient(t)
	localErr := errors.New("local source failure")
	if _, err := client.Upload(context.Background(), "partial", failingStorageReader{localErr}); !errors.Is(err, localErr) {
		t.Fatalf("local error changed: %v", err)
	}
	server.mu.Lock()
	_, exists := server.objects["projects/default/objects/partial"]
	server.mu.Unlock()
	if exists {
		t.Fatal("partial input committed")
	}

}

func TestStorageSecureModeDoesNotDowngrade(t *testing.T) {
	_, server, _ := newStorageTestClient(t)
	secure, cleanup, err := NewStorage(&conf.Service{Storage: &conf.Service_Storage{
		Addr: server.addr, Timeout: durationpb.New(200 * time.Millisecond),
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if _, err := secure.GenLink(context.Background(), "object"); err == nil {
		t.Fatal("TLS silently fell back to plaintext")
	}
	if server.linkCalls.Load() != 0 {
		t.Fatal("secure client made a plaintext RPC")
	}
}

func TestStorageTracePropagation(t *testing.T) {
	previous := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	defer otel.SetTextMapPropagator(previous)
	client, _, _ := newStorageTestClient(t)
	traceID, _ := trace.TraceIDFromHex("00112233445566778899aabbccddeeff")
	spanID, _ := trace.SpanIDFromHex("0011223344556677")
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	header, err := client.GenLink(ctx, "trace")
	if err != nil || !strings.Contains(header, traceID.String()) {
		t.Fatalf("trace propagation: %s %v", header, err)
	}
}

func TestPaginationQueryOwnership(t *testing.T) {
	_, db := newTestRepo(t)
	base := db.Where("status = ?", biz.TodoStatusActive)
	for name, query := range map[string]*gorm.DB{
		"order":  base.Order("id"),
		"limit":  base.Limit(1),
		"offset": base.Offset(1),
		"nested scope": db.Scopes(func(tx *gorm.DB) *gorm.DB {
			return tx.Scopes(func(tx *gorm.DB) *gorm.DB { return tx.Offset(1) })
		}),
		"scope": db.Scopes(func(tx *gorm.DB) *gorm.DB { return tx.Order("id") }),
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := pagegorm.Find[todoRecord](query, ordering.OrderBy{}, pagination.Page{Size: 2}); !kratoserrors.IsBadRequest(err) {
				t.Fatalf("conflicting query accepted: %v", err)
			}
		})
	}
	base = db.Where("status = ?", biz.TodoStatusActive)
	for range 2 {
		if _, cursor, err := pagegorm.Find[todoRecord](base, ordering.OrderBy{}, pagination.Page{Size: 2}); err != nil || !cursor.IsZero() {
			t.Fatalf("empty page or reusable query: %v %v", cursor, err)
		}
		if _, exists := base.Statement.Clauses["LIMIT"]; exists {
			t.Fatal("pagination mutated base query")
		}
		if _, exists := base.Statement.Clauses["ORDER BY"]; exists {
			t.Fatal("pagination mutated base ordering")
		}
	}
}

func TestPaginationFinalCursor(t *testing.T) {
	repo, _ := newTestRepo(t)
	ctx := context.Background()
	for range 4 {
		if err := repo.CreateTodo(ctx, &biz.Todo{Status: biz.TodoStatusActive, Project: "default", Title: "same"}); err != nil {
			t.Fatal(err)
		}
	}
	first, cursor, err := repo.ListTodos(ctx, biz.ListPage(pagination.Page{Size: 2}))
	if err != nil || len(first) != 2 || cursor == nil {
		t.Fatalf("first page: %v %v %v", first, cursor, err)
	}
	last, end, err := repo.ListTodos(ctx, biz.ListPage(pagination.Page{Size: 2, Cursor: cursor}))
	if err != nil || len(last) != 2 || end != nil || first[1].ID == last[0].ID {
		t.Fatalf("full last page: %v %v %v", last, end, err)
	}
}

func TestTodoListStatusPolicyBelongsToUsecase(t *testing.T) {
	repo, db := newTestRepo(t)
	ctx := context.Background()
	rows := []todoRecord{
		{Project: "default", ID: uuid.New(), Title: "active", Status: biz.TodoStatusActive},
		{Project: "default", ID: uuid.New(), Title: "deleted", Status: biz.TodoStatusDeleted},
	}
	if err := db.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	all, cursor, err := repo.ListTodos(ctx)
	if err != nil || len(all) != 2 || cursor != nil {
		t.Fatalf("repo imposed status policy: %v %v %v", all, cursor, err)
	}
	uc := biz.NewUsecase(repo, nil, nil, nil, nil, nil)
	for _, parent := range []string{"projects/default", "projects/-"} {
		items, cursor, err := uc.ListTodos(ctx, testProjectName(parent), biz.ListFilter(parseFilter(t, `title="active" OR title="deleted"`)))
		if err != nil || len(items) != 1 || items[0].Status != biz.TodoStatusActive || cursor != nil {
			t.Fatalf("business status policy (%s): %v %v %v", parent, items, cursor, err)
		}
	}
}

func testTodoRepo(t *testing.T, d *Data) biz.TodoRepo {
	t.Helper()
	repo, err := NewTodoRepo(d)
	if err != nil {
		t.Fatal(err)
	}
	return repo
}

func TestTodoModelConfiguration(t *testing.T) {
	_, db := newTestRepo(t)
	if err := pagegorm.Validate[todoRecord](db); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"id", "project", "created_at", "updated_at", "missing"} {
		if _, err := pagegorm.Updates(db, &todoRecord{}, []string{field}); err == nil {
			t.Fatalf("writable %s", field)
		}
	}
	if _, err := pagegorm.Updates(db, &todoRecord{}, []string{"title", "content", "completed", "status"}); err != nil {
		t.Fatal(err)
	}
}

// Policy errors are caught during repository initialization, not the first query.
type invalidSortRecord struct{ todoRecord }

func (invalidSortRecord) SortableFields() []string { return []string{"missing"} }

type invalidReadOnlyRecord struct{ todoRecord }

func (invalidReadOnlyRecord) ReadOnlyFields() []string { return []string{"missing"} }

func TestInvalidRecordPolicies(t *testing.T) {
	_, db := newTestRepo(t)
	if err := pagegorm.Validate[invalidSortRecord](db); err == nil {
		t.Fatal("unknown sortable column accepted")
	}
	if err := pagegorm.Validate[invalidReadOnlyRecord](db); err == nil {
		t.Fatal("unknown read-only column accepted")
	}
}

// A second PO exercises the public query seam without Todo's UUID or timestamps.
type querySample struct {
	Key   int64 `gorm:"primaryKey"`
	Score int64
	Label string
}

func (querySample) SortableFields() []string { return []string{"score"} }
func (querySample) ReadOnlyFields() []string { return []string{"label"} }
func TestQueryPolicySecondModel(t *testing.T) {
	_, db := newTestRepo(t)
	if err := db.AutoMigrate(&querySample{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&[]querySample{{Key: 1, Score: 5}, {Key: 2, Score: 5}, {Key: 3, Score: 6}}).Error; err != nil {
		t.Fatal(err)
	}
	order := ordering.OrderBy{Fields: []ordering.Field{{Path: "score"}}}
	rows, cursor, err := pagegorm.Find[querySample](db, order, pagination.Page{Size: 2})
	if err != nil || len(rows) != 2 || cursor == nil {
		t.Fatalf("first page: %v %v", rows, err)
	}
	rows, cursor, err = pagegorm.Find[querySample](db, order, pagination.Page{Size: 2, Cursor: cursor})
	if err != nil || len(rows) != 1 || rows[0].Key != 3 || cursor != nil {
		t.Fatalf("last page: %v %v", rows, err)
	}
	for _, name := range []string{"key", "label"} {
		if _, err := pagegorm.Updates(db, &querySample{}, []string{name}); err == nil {
			t.Fatalf("writable %s", name)
		}
	}
	values, err := pagegorm.Updates(db, &querySample{}, []string{"score"})
	if err != nil || values["score"] != int64(0) {
		t.Fatalf("zero update: %v %v", values, err)
	}
}
