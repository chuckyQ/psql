package psql_test

import (
	"context"
	"fmt"
	"testing"
	"uuid"

	"github.com/chuckyQ/psql"
)

func TestBasic(t *testing.T) {

	ctx := context.TODO()

	conn, err := psql.Connect(ctx, "localhost", 5432, "testing", "postgres", "postgres")
	if err != nil {
		t.Fatal(err.Error())
	}

	nulls, data, columns, types, err := conn.ExecPrepared(
		ctx,
		"SELECT * FROM users WHERE user_id = $1",
		"usr_PsH8B3laDkj6xHiSchd65CahZ",
	)

	fmt.Printf("Error: %v\n", err)
	fmt.Printf("Columns (%d): %#v\n", len(columns), columns)
	fmt.Printf("Types (%d): %#v\n", len(types), types)
	fmt.Printf("Data: %#v\n", data)
	fmt.Printf("Nulls: %#v\n", nulls)

}

func TestNulls(t *testing.T) {

	ctx := context.TODO()

	client, err := psql.NewClient(ctx, psql.Config{
		Database: "testing",
		User:     "postgres",
		Password: "postgres",
	})

	if err != nil {
		t.Fatalf("Failed with error %v", err.Error())
	}

	err = client.Execute(ctx, `INSERT INTO users(username, email) VALUES('username', NULL)`)
	if err != nil {
		t.Fatalf("Failed with error %v", err.Error())
	}

	type User struct {
		ID       *uuid.UUID `psql:"id"`
		Username *string    `psql:"username"`
		Email    *string    `psql:"email"`
	}

	var users []User
	err = client.Query(ctx, `SELECT * FROM users`, &users)
	if err != nil {
		t.Fatalf("Failed with error %v", err.Error())
	}

	fmt.Println(users)

}
