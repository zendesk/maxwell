package com.zendesk.maxwell.schema.ddl;

import com.zendesk.maxwell.schema.Table;
import com.zendesk.maxwell.schema.columndef.ColumnDef;

import java.util.List;

class ChangeColumnMod extends ColumnMod {
	public ColumnDef definition;
	public ColumnPosition position;
	private final boolean ifExists;

	public ChangeColumnMod(String name, ColumnDef d, ColumnPosition position, boolean ifExists) {
		super(name);
		this.definition = d;
		this.position = position;
		this.ifExists = ifExists;
	}

	@Override
	public boolean shouldSkip(Table oldTable) {
		return ifExists && oldTable.findColumn(name) == null;
	}

	@Override
	public void apply(Table table, List<DeferredPositionUpdate> deferred) throws InvalidSchemaError {
		int idx = originalIndex(table);
		table.changeColumn(idx, position, definition, deferred);
	}
}

