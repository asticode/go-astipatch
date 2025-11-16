package astipatch

type Patcher interface {
	Init() error
	Load(path string) error
	Patch() error
	Rollback() error
}

type Storer interface {
	DeleteLastBatch() error
	Delta(patches []string) ([]string, error)
	Init() error
	InsertBatch(patches []string) error
	LastBatch() ([]string, error)
}
