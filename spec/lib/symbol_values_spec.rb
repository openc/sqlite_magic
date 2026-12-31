require_relative '../spec_helper'
require 'sqlite_magic'

describe SqliteMagic::Connection, 'symbol values' do
  before do
    @connection = SqliteMagic::Connection.new(':memory:')
  end

  after do
    @connection.close
  end

  it 'binds symbols as strings without altering the input rows or other types' do
    rows = [
      { :id => 1, :state => :open, :count => 3 }.freeze,
      { :id => 2, :state => :"can't wait", :count => nil }.freeze
    ]
    @connection.save_data([:id], rows, 'items')
    @connection.execute('SELECT * FROM items ORDER BY id').should == [
      { 'id' => 1, 'state' => 'open', 'count' => 3 },
      { 'id' => 2, 'state' => "can't wait", 'count' => nil }
    ]
    rows.first[:state].should == :open
  end

  it 'updates only the matching key when the replacement value is a symbol' do
    @connection.save_data([:id], [{ :id => 1, :state => 'a' },
                                  { :id => 2, :state => 'b' }], 'items')
    @connection.insert_or_update([:id], { :id => 1, :state => :updated }, 'items')
    @connection.execute('SELECT state FROM items ORDER BY id').should == [
      { 'state' => 'updated' }, { 'state' => 'b' }
    ]
  end

  it 'accepts symbols in insert_or_update with string keys' do
    row = { 'id' => :key, 'state' => :done }.freeze
    @connection.insert_or_update(['id'], row, 'items')
    @connection.execute('SELECT * FROM items').should == [
      { 'id' => 'key', 'state' => 'done' }
    ]
  end
end
