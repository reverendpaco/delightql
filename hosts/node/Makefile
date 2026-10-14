# The binding loads the C library it is given at run time: DELIGHTQL_LIB_PATH
# names it (the repository's `make cabi` builds one). Building the binding is
# installing its one dependency.

.PHONY: all clean

all: node_modules

node_modules: package.json package-lock.json
	npm ci
	@touch $@

clean:
	rm -rf node_modules
