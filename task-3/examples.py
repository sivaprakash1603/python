"""
ORM Usage Examples and Test Cases
Demonstrates all ORM features: models, CRUD, filtering, chaining, and relationships.
"""

from orm import Model, CharField, IntegerField, ForeignKey, ValidationError, Database
import os


# ============================================================================
# Example 1: Model Definitions
# ============================================================================

class User(Model):
    """User model with name, email, and age."""
    name = CharField(max_length=100)
    email = CharField(max_length=255, unique=True)
    age = IntegerField(nullable=True)


class Post(Model):
    """Post model with title and author (ForeignKey)."""
    title = CharField(max_length=200)
    author = ForeignKey(User, related_name="posts")


# ============================================================================
# Helper Functions
# ============================================================================

def print_section(title: str):
    """Print a formatted section header."""
    print(f"\n{'='*80}")
    print(f"  {title}")
    print('='*80 + "\n")


def cleanup_db():
    """Remove existing database to start fresh."""
    if os.path.exists("db.sqlite3"):
        os.remove("db.sqlite3")
    print("Database cleaned.\n")


# ============================================================================
# Main Examples
# ============================================================================

def example_1_create_tables():
    """Example 1: Create tables from model definitions."""
    print_section("Example 1: Create Tables")

    User.create_table()
    print()
    Post.create_table()


def example_2_create_records():
    """Example 2: Create and save records."""
    print_section("Example 2: Create and Save Records")

    # Create user instances
    alice = User(name="Alice", email="alice@example.com", age=30)
    bob = User(name="Bob", email="bob@example.com", age=25)
    charlie = User(name="Charlie", email="charlie@example.com", age=35)

    # Save to database
    alice.save()
    bob.save()
    charlie.save()


def example_3_retrieve_all():
    """Example 3: Retrieve all records."""
    print_section("Example 3: Retrieve All Records")

    users = User.all()
    print(f"Retrieved {len(users)} users:")
    for user in users:
        print(f"  {user}")


def example_4_filter_simple():
    """Example 4: Simple filtering."""
    print_section("Example 4: Simple Filtering")

    # Filter by exact name
    print("Users with name='Alice':")
    users = User.filter(name__exact="Alice").all()
    for user in users:
        print(f"  {user}")

    print()

    # Filter by age greater than or equal to 30
    print("Users with age >= 30:")
    users = User.filter(age__gte=30).all()
    for user in users:
        print(f"  {user}")


def example_5_query_chaining():
    """Example 5: Query chaining with filter and order_by."""
    print_section("Example 5: Query Chaining: Filter + Order By")

    print("Users with age >= 25, ordered by name DESC:")
    users = User.filter(age__gte=25).order_by("-name").all()
    for user in users:
        print(f"  {user}")


def example_6_relationships():
    """Example 6: Create related records and lazy loading."""
    print_section("Example 6: ForeignKey Relationships & Lazy Loading")

    # Get alice from database
    alice = User.filter(name__exact="Alice").first()
    print(f"Retrieved user: {alice}\n")

    # Create posts
    post1 = Post(title="Hello World", author=alice.id)
    post2 = Post(title="ORM Tutorial", author=alice.id)
    post1.save()
    post2.save()

    print()

    # Lazy-load related posts
    print("Alice's posts (accessed via alice.posts lazy-loaded relationship):")
    alice_posts = alice.posts  # Triggers SQL query via lazy loading
    for post in alice_posts:
        print(f"  {post}")


def example_7_query_operators():
    """Example 7: Various query operators."""
    print_section("Example 7: Query Operators (__exact, __gt, __lt, __gte, __lte)")

    # Greater than
    print("Users with age > 25:")
    print([u for u in User.filter(age__gt=25).all()])

    print()

    # Less than
    print("Users with age < 30:")
    print([u for u in User.filter(age__lt=30).all()])

    print()

    # Less than or equal
    print("Users with age <= 25:")
    print([u for u in User.filter(age__lte=25).all()])


def example_8_update_record():
    """Example 8: Update an existing record."""
    print_section("Example 8: Update Record")

    # Retrieve Alice
    alice = User.filter(name__exact="Alice").first()
    print(f"Original: {alice}\n")

    # Modify and save
    alice.age = 31
    alice.save()

    print()

    # Verify update
    alice_updated = User.filter(name__exact="Alice").first()
    print(f"After update: {alice_updated}")


def example_9_delete_record():
    """Example 9: Delete a record."""
    print_section("Example 9: Delete Record")

    # Retrieve Bob
    bob = User.filter(name__exact="Bob").first()
    print(f"Deleting: {bob}\n")

    bob.delete()

    print()

    # Verify deletion
    all_users = User.all()
    print(f"Remaining users: {len(all_users)}")
    for user in all_users:
        print(f"  {user}")


def example_10_validation():
    """Example 10: Field validation."""
    print_section("Example 10: Field Validation")

    # Test 1: max_length violation
    print("Test 1: max_length violation")
    try:
        user = User(name="A" * 101, email="test@example.com")
        user.save()
    except ValidationError as e:
        print(f"  ✓ Caught ValidationError: {e}\n")

    # Test 2: unique constraint (email already exists)
    print("Test 2: Duplicate email (if checked at save time)")
    try:
        duplicate = User(name="Duplicate User", email="alice@example.com", age=40)
        duplicate.save()
        print("  (Unique constraint would be checked at database level)\n")
    except Exception as e:
        print(f"  ✓ Caught error: {e}\n")

    # Test 3: nullable field (age is nullable)
    print("Test 3: Nullable field with None value")
    try:
        user = User(name="Test User", email="test_nullable@example.com", age=None)
        user.save()
        print(f"  ✓ Created user with nullable age: {user}\n")
    except ValidationError as e:
        print(f"  ✗ Unexpected error: {e}\n")


# ============================================================================
# Run All Examples
# ============================================================================

if __name__ == "__main__":
    # Clean database to start fresh
    cleanup_db()

    # Run examples
    example_1_create_tables()
    example_2_create_records()
    example_3_retrieve_all()
    example_4_filter_simple()
    example_5_query_chaining()
    example_6_relationships()
    example_7_query_operators()
    example_8_update_record()
    example_9_delete_record()
    example_10_validation()

    print_section("All Examples Completed")
    print("Database file: db.sqlite3")
