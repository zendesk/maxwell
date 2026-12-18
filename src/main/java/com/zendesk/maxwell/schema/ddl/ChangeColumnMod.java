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
	public void apply(Table table, List<DeferredPositionUpdate> deferred) throws InvalidSchemaError {
		apply(table, table, deferred);
	}

	@Override
	public void apply(Table oldTable, Table table, List<DeferredPositionUpdate> deferred) throws InvalidSchemaError {
		// MariaDB checks IF EXISTS before any clause in the ALTER takes effect.
		if ( ifExists && oldTable.findColumn(name) == null )
			return;

		int idx = originalIndex(table);
		table.changeColumn(idx, position, definition, deferred);
	}
}

