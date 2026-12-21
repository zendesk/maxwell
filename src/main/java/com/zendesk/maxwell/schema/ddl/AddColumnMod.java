package com.zendesk.maxwell.schema.ddl;

import com.zendesk.maxwell.schema.Table;
import com.zendesk.maxwell.schema.columndef.ColumnDef;

import java.util.List;

class AddColumnMod extends ColumnMod {
	public ColumnDef definition;
	public ColumnPosition position;
	private final boolean ifNotExists;

	public AddColumnMod(String name, ColumnDef d, ColumnPosition position, boolean ifNotExists) {
		super(name);
		this.definition = d;
		this.position = position;
		this.ifNotExists = ifNotExists;
	}

	@Override
	public boolean shouldSkip(Table table) {
		return ifNotExists && table.findColumn(name) != null;
	}

	@Override
	public void apply(Table table, List<DeferredPositionUpdate> deferred) throws InvalidSchemaError {
		// MariaDB also checks columns added earlier in the same ALTER.
		if ( shouldSkip(table) )
			return;

		int index = position.index(table, null);

		if ( index == ColumnPosition.AFTER_NOT_FOUND) {
			deferred.add(new DeferredPositionUpdate(definition.getName(), position));
			index = 0;
		}

		table.addColumn(index, this.definition);

	}
}

