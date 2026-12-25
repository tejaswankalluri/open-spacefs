package drive

import "errors"

// HoldFile locks the file that is open under this name, as a call that takes long does.
func (d *Drive) HoldFile(name string) (release func(), err error) {
	a, err := d.Resolve(bg, name)
	if err != nil {
		return nil, err
	}
	defer d.Forget(a.ID, 1)
	d.mu.Lock()
	f := d.ids[a.ID].file
	d.mu.Unlock()
	if f == nil {
		return nil, errors.New("it is not open")
	}
	f.mu.Lock()
	return f.mu.Unlock, nil
}

// Retired returns how many IDs were given up.
func (d *Drive) Retired() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.retired
}
